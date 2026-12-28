// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "cri/api.pb.h"
// CRI signal enums must be included before system signal macros.

#include <absl/cleanup/cleanup.h>
#include <gtest/gtest.h>
#include <sys/stat.h>

#include <fstream>

// Use the real config parser without running the daemon entry point.
#define main CranedMainForConfigTest
#include "../../src/Craned/Core/Craned.cpp"
#undef main

namespace {

class CranedCompletionConfigTest : public ::testing::Test {
 protected:
  void SetUp() override { original_ = g_config.CranedConf; }
  void TearDown() override { g_config.CranedConf = original_; }

 private:
  Craned::Config::CranedConfig original_{};
};

TEST_F(CranedCompletionConfigTest, DefaultsAndAcceptsExplicitTimeout) {
  ParseCranedConfig(YAML::Load("Craned: {}"));
  EXPECT_EQ(g_config.CranedConf.SupervisorCompletionTimeoutSec, 30U);

  ParseCranedConfig(YAML::Load("Craned: {SupervisorCompletionTimeout: 60}"));
  EXPECT_EQ(g_config.CranedConf.SupervisorCompletionTimeoutSec, 60U);
}

TEST_F(CranedCompletionConfigTest, RejectsInvalidTimeoutWithFieldName) {
  for (const char* value : {"0", "-1", "4294967296", "1.5"}) {
    SCOPED_TRACE(value);
    EXPECT_EXIT(
        {
          spdlog::set_default_logger(spdlog::stderr_color_mt("config-test"));
          ParseCranedConfig(
              YAML::Load(std::string("Craned: {SupervisorCompletionTimeout: ") +
                         value + "}"));
        },
        ::testing::ExitedWithCode(1),
        "Craned[.]SupervisorCompletionTimeout must be a positive integer");
  }
}

TEST_F(CranedCompletionConfigTest, KillWaitDefaultsAndAcceptsBoundaries) {
  ParseCranedConfig(YAML::Load("{}"));
  EXPECT_EQ(g_config.CranedConf.KillWaitSec, 30U);
  for (uint32_t seconds : {0U, 5U, 60U, 65533U}) {
    ParseCranedConfig(
        YAML::Load("Craned: {KillWait: " + std::to_string(seconds) + "}"));
    EXPECT_EQ(g_config.CranedConf.KillWaitSec, seconds);
  }
}

TEST_F(CranedCompletionConfigTest, RejectsInvalidKillWaitWithFieldName) {
  for (const char* value : {"-1", "65534", "4294967296", "1.5", "invalid"}) {
    SCOPED_TRACE(value);
    EXPECT_EXIT(
        {
          spdlog::set_default_logger(spdlog::stderr_color_mt("killwait-test"));
          ParseCranedConfig(
              YAML::Load(std::string("Craned: {KillWait: ") + value + "}"));
        },
        ::testing::ExitedWithCode(1),
        "Craned[.]KillWait must be an integer between 0 and 65533");
  }
}

TEST_F(CranedCompletionConfigTest, PidsPolicyDefaultsAndAcceptsValidConfigs) {
  ParseCranedConfig(YAML::Load("{}"));
  EXPECT_TRUE(g_config.CranedConf.ConstrainPids);
  EXPECT_EQ(g_config.CranedConf.PidsMaxPerCpu, 1024U);
  EXPECT_EQ(g_config.CranedConf.MinPidsMax, 512U);
  EXPECT_EQ(g_config.CranedConf.MaxPidsMax, 0U);

  ParseCranedConfig(
      YAML::Load("Craned: {ConstrainPids: false, PidsMaxPerCpu: 256, "
                 "MinPidsMax: 128, MaxPidsMax: 2048}"));
  EXPECT_FALSE(g_config.CranedConf.ConstrainPids);
  EXPECT_EQ(g_config.CranedConf.PidsMaxPerCpu, 256U);
  EXPECT_EQ(g_config.CranedConf.MinPidsMax, 128U);
  EXPECT_EQ(g_config.CranedConf.MaxPidsMax, 2048U);

  ParseCranedConfig(
      YAML::Load("Craned: {PidsMaxPerCpu: 0, MinPidsMax: 64, MaxPidsMax: 64}"));
  EXPECT_TRUE(g_config.CranedConf.ConstrainPids);
  EXPECT_EQ(g_config.CranedConf.PidsMaxPerCpu, 0U);
  EXPECT_EQ(g_config.CranedConf.MinPidsMax, 64U);
  EXPECT_EQ(g_config.CranedConf.MaxPidsMax, 64U);

  ParseCranedConfig(
      YAML::Load("Craned: {PidsMaxPerCpu: 0, MinPidsMax: 0, MaxPidsMax: 256}"));
  EXPECT_TRUE(g_config.CranedConf.ConstrainPids);
  EXPECT_EQ(g_config.CranedConf.PidsMaxPerCpu, 0U);
  EXPECT_EQ(g_config.CranedConf.MinPidsMax, 0U);
  EXPECT_EQ(g_config.CranedConf.MaxPidsMax, 256U);

  ParseCranedConfig(YAML::Load(
      "Craned: {ConstrainPids: false, PidsMaxPerCpu: 0, MinPidsMax: 0, "
      "MaxPidsMax: 0}"));
  EXPECT_FALSE(g_config.CranedConf.ConstrainPids);
  EXPECT_EQ(g_config.CranedConf.PidsMaxPerCpu, 0U);
  EXPECT_EQ(g_config.CranedConf.MinPidsMax, 0U);
  EXPECT_EQ(g_config.CranedConf.MaxPidsMax, 0U);
}

TEST_F(CranedCompletionConfigTest, RejectsInvalidPidsPolicyWithFieldName) {
  for (const char* value :
       {"invalid", "123", "[true]", "null", "\"\"", "{a: 1}"}) {
    SCOPED_TRACE(value);
    EXPECT_EXIT(
        {
          spdlog::set_default_logger(
              spdlog::stderr_color_mt("constrain-pids-test"));
          ParseCranedConfig(YAML::Load(std::string("Craned: {ConstrainPids: ") +
                                       value + "}"));
        },
        ::testing::ExitedWithCode(1),
        "Craned[.]ConstrainPids must be a boolean");
  }
  for (const char* field : {"PidsMaxPerCpu", "MinPidsMax", "MaxPidsMax"}) {
    for (const char* value :
         {"-1", "1.5", "invalid", "[1]", "null", "\"\"", "{a: 1}"}) {
      SCOPED_TRACE(std::string(field) + "=" + value);
      EXPECT_EXIT(
          {
            spdlog::set_default_logger(
                spdlog::stderr_color_mt("pids-limit-test"));
            ParseCranedConfig(YAML::Load(std::string("Craned: {") + field +
                                         ": " + value + "}"));
          },
          ::testing::ExitedWithCode(1),
          std::string("Craned[.]") + field + " must be a non-negative integer");
    }
  }
  EXPECT_EXIT(
      {
        spdlog::set_default_logger(spdlog::stderr_color_mt("pids-range-test"));
        ParseCranedConfig(
            YAML::Load("Craned: {MinPidsMax: 512, MaxPidsMax: 256}"));
      },
      ::testing::ExitedWithCode(1),
      "Craned[.]MinPidsMax cannot exceed Craned[.]MaxPidsMax");
  for (const char* cfg :
       {"Craned: {ConstrainPids: true, PidsMaxPerCpu: 0, MinPidsMax: 0, "
        "MaxPidsMax: 0}",
        "Craned: {PidsMaxPerCpu: 0, MinPidsMax: 0}"}) {
    SCOPED_TRACE(cfg);
    EXPECT_EXIT(
        {
          spdlog::set_default_logger(
              spdlog::stderr_color_mt("pids-all-zero-test"));
          ParseCranedConfig(YAML::Load(cfg));
        },
        ::testing::ExitedWithCode(1),
        "When Craned[.]ConstrainPids is true, at least one of "
        "Craned[.]PidsMaxPerCpu, Craned[.]MinPidsMax, or Craned[.]MaxPidsMax "
        "must be greater than 0");
  }
}

TEST(CranedStartupTest,
     RelativeLogPathSurvivesDirectorySetupAndWorkingDirectoryChange) {
  std::string pattern = "/tmp/crane-log-startup-XXXXXX";
  ASSERT_NE(mkdtemp(pattern.data()), nullptr);
  const std::filesystem::path root{pattern};
  absl::Cleanup cleanup = [&] { std::filesystem::remove_all(root); };
  std::array<char, HOST_NAME_MAX + 1> hostname{};
  ASSERT_EQ(gethostname(hostname.data(), hostname.size()), 0);
  const auto config = root / "config.yaml";
  const auto plugin = root / "plugin.yaml";
  std::ofstream(plugin) << "Enabled: false\n";
  std::ofstream(config)
      << "CraneBaseDir: " << (root / "state").string() << "\n"
      << "ClusterName: log-test\nControlMachine: localhost\n"
      << "Supervisor:\n  Path: /proc/self/exe\n"
      << "Craned:\n  MaxLogFileSize: 1K\n  MaxLogFileNum: 2\n"
      << "Nodes:\n  - name: " << hostname.data()
      << "\n    NodeAddr: 127.0.0.1\n    cpu: 1\n    memory: 1G\n"
      << "Partitions:\n  - name: test\n    nodes: " << hostname.data() << "\n";
  std::vector<std::string> args{
      "craned",        "--config-file", config.string(), "--plugin-config",
      plugin.string(), "--log-file",    "craned.log"};
  std::vector<char*> argv;
  for (auto& arg : args) argv.push_back(arg.data());
  argv.push_back(nullptr);

  EXPECT_EXIT(
      {
        std::filesystem::current_path(root);
        ParseConfig(static_cast<int>(args.size()), argv.data());
        if (g_config.CranedLogFile != root / "craned.log") _exit(2);
        CreateRequiredDirectories();
        // Daemonization changes cwd before startup and later log rotations.
        std::filesystem::current_path(root / "state");
        CreateRequiredDirectories();
        spdlog::logger logger("rotation-test",
                              spdlog::default_logger()->sinks().front());
        logger.info("{}", std::string(2048, 'x'));
        logger.flush();
        if (!std::filesystem::exists(root / "craned.1.log") ||
            std::filesystem::exists(root / "state" / "craned.log"))
          _exit(3);
        spdlog::shutdown();
        _exit(0);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST(CranedContainerBaselineTest,
     CreateRequiredDirectoriesSecuresPodStateDirOnlyWhenContainerEnabled) {
  const auto old_base = g_config.CraneBaseDir;
  const auto old_script = g_config.CranedScriptDir;
  const auto old_supv_log = g_config.Supervisor.LogDir;
  const auto old_craned_log = g_config.CranedLogFile;
  const bool old_container_enabled = g_config.Container.Enabled;
  absl::Cleanup restore = [&] {
    g_config.CraneBaseDir = old_base;
    g_config.CranedScriptDir = old_script;
    g_config.Supervisor.LogDir = old_supv_log;
    g_config.CranedLogFile = old_craned_log;
    g_config.Container.Enabled = old_container_enabled;
  };

  std::string pattern = "/tmp/crane-pod-state-dir-XXXXXX";
  ASSERT_NE(mkdtemp(pattern.data()), nullptr);
  const std::filesystem::path root(pattern);
  absl::Cleanup dir_cleanup = [&] { std::filesystem::remove_all(root); };

  g_config.CraneBaseDir = root / "state";
  g_config.CranedScriptDir = g_config.CraneBaseDir / kDefaultCranedScriptDir;
  g_config.Supervisor.LogDir = g_config.CraneBaseDir / "supervisor";
  g_config.CranedLogFile = g_config.CraneBaseDir / kDefaultCranedLogPath;

  const auto pod_dir = g_config.CraneBaseDir / kDefaultPodStateDir;
  g_config.Container.Enabled = false;
  CreateRequiredDirectories();
  EXPECT_FALSE(std::filesystem::exists(pod_dir));

  g_config.Container.Enabled = true;
  CreateRequiredDirectories();
  struct stat st{};
  ASSERT_EQ(stat(pod_dir.c_str(), &st), 0);
  EXPECT_EQ(st.st_mode & 07777, 0700);
  EXPECT_EQ(st.st_uid, geteuid());
}

}  // namespace
