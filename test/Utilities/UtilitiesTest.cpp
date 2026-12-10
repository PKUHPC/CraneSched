/**
 * Copyright (c) 2024-2026 Peking University and Peking University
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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_join.h>
#include <grp.h>
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <sys/wait.h>

#include <atomic>
#include <barrier>
#include <fstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "crane/Logger.h"
#include "crane/OS.h"
#include "crane/String.h"

TEST(String, ParseNodeList) {
  using util::ParseHostList;

  std::string host_list{"aaa[1-2,3],bbb"};
  std::list<std::string> parsed_list;

  bool ok = ParseHostList(host_list, &parsed_list);
  GTEST_LOG_(INFO) << "Parsing result: " << ok;
  EXPECT_TRUE(ok);

  if (ok) {
    std::string parsed_list_str = absl::StrJoin(parsed_list, " ");
    GTEST_LOG_(INFO) << "Parsed List: " << parsed_list_str;
    EXPECT_EQ(parsed_list_str, "aaa1 aaa2 aaa3 bbb");
  }
}

TEST(String, ShortHostnameKeepsTheFirstDnsLabel) {
  EXPECT_EQ(util::ShortHostname("node01.pku.edu.cn"), "node01");
  EXPECT_EQ(util::ShortHostname("node01"), "node01");
}

TEST(String, TlsHostnameQualifiesOnlyShortNames) {
  EXPECT_EQ(util::TlsHostname("node01", "crane.local"), "node01.crane.local");
  EXPECT_EQ(util::TlsHostname("node01.pku.edu.cn", "crane.local"),
            "node01.pku.edu.cn");
  EXPECT_EQ(util::TlsHostname("node01", ""), "node01");
  EXPECT_EQ(util::TlsHostname("", "crane.local"), "");
}

TEST(String, ParseHostListKeepsDeterministicOrder) {
  using util::ParseHostList;

  std::list<std::string> parsed_list;
  ASSERT_TRUE(ParseHostList("node[02,01],node03", &parsed_list));
  EXPECT_EQ(absl::StrJoin(parsed_list, " "), "node02 node01 node03");

  parsed_list.clear();
  ASSERT_TRUE(ParseHostList("rack[1-2]n[01-02]", &parsed_list));
  EXPECT_EQ(absl::StrJoin(parsed_list, " "),
            "rack1n01 rack1n02 rack2n01 rack2n02");
}

TEST(String, ParseHostListSupportsSharedNonDotSuffix) {
  using util::ParseHostList;

  std::list<std::string> parsed_list;
  ASSERT_TRUE(ParseHostList("b1u01n1,b2u[05,02]n3,b3u03n4", &parsed_list));
  EXPECT_EQ(absl::StrJoin(parsed_list, " "), "b1u01n1 b2u05n3 b2u02n3 b3u03n4");

  parsed_list.clear();
  ASSERT_TRUE(ParseHostList("node[01-02]-gpu", &parsed_list));
  EXPECT_EQ(absl::StrJoin(parsed_list, " "), "node01-gpu node02-gpu");
}

TEST(String, ParseHostListSupportsSlurmHostlistForms) {
  using util::ParseHostList;

  const std::vector<std::pair<std::string, std::string>> test_cases = {
      {"node[01,03-04]", "node01 node03 node04"},
      {"node[01-02].example.com", "node01.example.com node02.example.com"},
      {"node[08,10-11],login", "node08 node10 node11 login"},
      {"gpu[01-02]a[1-2]-x", "gpu01a1-x gpu01a2-x gpu02a1-x gpu02a2-x"},
      {"node[01, 03], node05", "node01 node03 node05"},
      {"node[01]foo[02]", "node01foo02"},
  };

  for (const auto& [host_string, expected] : test_cases) {
    SCOPED_TRACE(host_string);
    std::list<std::string> parsed_list;
    ASSERT_TRUE(ParseHostList(host_string, &parsed_list));
    EXPECT_EQ(absl::StrJoin(parsed_list, " "), expected);
  }
}

TEST(String, ParseHostListRejectsMalformedExpressions) {
  using util::ParseHostList;

  const std::vector<std::string> malformed_host_lists = {
      "node[01",   "node01]",   "node[[01]]",   "node[]",
      "node[01,]", "node[,01]", "node[01,,02]", "node[foo]",
      "node[01-]", "node[-02]", "node[01-02",   "node[01]tail]",
  };

  for (const auto& host_string : malformed_host_lists) {
    SCOPED_TRACE(host_string);
    std::list<std::string> parsed_list;
    EXPECT_FALSE(ParseHostList(host_string, &parsed_list));
  }
}

TEST(String, HostNameListToStr) {
  using util::HostNameListToStr;

  clock_t start, end;
  start = clock();
  std::string host_list{
      "a[01-99]s[01-05]c[001-100],a[30-40,501-600]s[03-07]c[201-300]"};
  std::list<std::string> parsed_list;

  bool ok = util::ParseHostList(host_list, &parsed_list);
  EXPECT_TRUE(ok);
  GTEST_LOG_(INFO) << "n: " << parsed_list.size();

  end = clock();
  double elapsedTime = static_cast<double>(end - start) / CLOCKS_PER_SEC;
  GTEST_LOG_(INFO) << "ParseHostList time: " << elapsedTime << "s";

  if (ok) {
    start = end;
    std::string res = util::HostNameListToStr(parsed_list);

    end = clock();
    elapsedTime = static_cast<double>(end - start) / CLOCKS_PER_SEC;
    GTEST_LOG_(INFO) << "HostNameListToStr time: " << elapsedTime << "s";

    EXPECT_EQ(res, host_list);
    GTEST_LOG_(INFO) << "Parsing result: " << res;
  }
}

TEST(String, HostNameListToStrKeepsLeadingZeros) {
  using util::HostNameListToStr;

  EXPECT_EQ(HostNameListToStr(std::list<std::string>{"ss1", "ss02"}),
            "ss[1,02]");
  EXPECT_EQ(HostNameListToStr(std::list<std::string>{"ss9", "ss10"}),
            "ss[9-10]");
  EXPECT_EQ(HostNameListToStr(std::list<std::string>{"ss08", "ss09", "ss10"}),
            "ss[08-10]");
}

TEST(String, ParseMemorySupportsEveryUnitAndRejectsOverflow) {
  using util::ParseMemory;

  EXPECT_EQ(ParseMemory("512B"), 512);
  EXPECT_EQ(ParseMemory("2K"), 2ULL * 1024);
  EXPECT_EQ(ParseMemory("2M"), 2ULL * 1024 * 1024);
  EXPECT_EQ(ParseMemory("2G"), 2ULL * 1024 * 1024 * 1024);
  EXPECT_EQ(ParseMemory("8T"), 8ULL * 1024 * 1024 * 1024 * 1024);

  // A value whose bytes would wrap around is an error, not a small node.
  EXPECT_FALSE(ParseMemory("17179869185G").has_value());
  EXPECT_FALSE(ParseMemory("17179869185T").has_value());
  EXPECT_FALSE(ParseMemory("2X").has_value());
  EXPECT_FALSE(ParseMemory("").has_value());
}

namespace {
class NumaTopologyTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern = "/tmp/crane-numa-topology-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    root_ = pattern;
  }

  void TearDown() override {
    if (!root_.empty()) std::filesystem::remove_all(root_);
  }

  void Write(const std::string& path, const std::string& contents) {
    std::filesystem::create_directories((root_ / path).parent_path());
    std::ofstream file(root_ / path);
    file << contents;
    ASSERT_TRUE(file.good());
  }

  std::filesystem::path root_;
};

TEST_F(NumaTopologyTest, PreservesSparseIdsAndCpuLessDomains) {
  Write("online", "0,2-3\n");
  Write("node0/cpulist", "0-2,7,1024\n");
  Write("node2/cpulist", "\n");
  Write("node3/cpulist", "5\n");
  auto result = util::os::GetNumaTopology(root_);
  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(result->size(), 3);
  EXPECT_EQ(result->at(0).numa_id, 0);
  EXPECT_EQ(result->at(0).cpu_ids, (std::set<uint32_t>{0, 1, 2, 7, 1024}));
  EXPECT_EQ(result->at(1).numa_id, 2);
  EXPECT_TRUE(result->at(1).cpu_ids.empty());
  EXPECT_EQ(result->at(2).numa_id, 3);
  EXPECT_EQ(result->at(2).cpu_ids, (std::set<uint32_t>{5}));

  NumaNodeInfo restored(static_cast<crane::grpc::NumaNodeInfo>(result->at(0)));
  EXPECT_EQ(restored.numa_id, result->at(0).numa_id);
  EXPECT_EQ(restored.cpu_ids, result->at(0).cpu_ids);
}

TEST_F(NumaTopologyTest, RejectsIncompleteAndMalformedSnapshots) {
  EXPECT_FALSE(util::os::GetNumaTopology(root_).has_value());
  Write("online", "0,2\n");
  Write("node0/cpulist", "0-3\n");
  EXPECT_FALSE(util::os::GetNumaTopology(root_).has_value());
  for (const auto* invalid : {"", "3-1\n", "1,,2\n", "x\n", "4294967296\n"}) {
    SCOPED_TRACE(invalid);
    Write("node2/cpulist", invalid);
    EXPECT_FALSE(util::os::GetNumaTopology(root_).has_value());
  }
  Write("online", "\n");
  EXPECT_FALSE(util::os::GetNumaTopology(root_).has_value());
}

class FilePermissionsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    old_umask_ = umask(0);
    old_logger_ = spdlog::default_logger();
    std::string pattern = "/tmp/crane-log-permissions-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    root_ = pattern;
    ASSERT_EQ(chmod(root_.c_str(), 0755), 0);
    directory_ = root_ / "supervisor";
    log_ = directory_ / "1.0.log";
  }

  void TearDown() override {
    spdlog::shutdown();
    spdlog::set_default_logger(std::move(old_logger_));
    umask(old_umask_);
    if (!root_.empty()) std::filesystem::remove_all(root_);
  }

  void Init(LogFilePolicy policy = LogFilePolicy::PRIVATE_DIRECTORY) {
    InitLogger(spdlog::level::info, log_, false, 64, 2,
               kDefaultAsyncLogQueueSize, kDefaultAsyncLogThreadCount,
               kDefaultAsyncLogBlockWhenFull, policy);
  }

  void Check(const std::filesystem::path& path, mode_t permissions,
             uid_t owner = geteuid(), gid_t group = getegid()) {
    struct stat st{};
    ASSERT_EQ(stat(path.c_str(), &st), 0) << path;
    EXPECT_EQ(st.st_mode & 07777, permissions) << path;
    EXPECT_EQ(st.st_uid, owner) << path;
    EXPECT_EQ(st.st_gid, group) << path;
  }

  std::filesystem::path root_, directory_, log_;

 private:
  mode_t old_umask_{};
  std::shared_ptr<spdlog::logger> old_logger_;
};

class PrivateLogFileTest : public FilePermissionsTest,
                           public ::testing::WithParamInterface<LogFilePolicy> {
 protected:
  void Init() { FilePermissionsTest::Init(GetParam()); }

  mode_t DirectoryMode() const {
    return GetParam() == LogFilePolicy::PRIVATE_DIRECTORY ? 0700 : 0755;
  }
};

INSTANTIATE_TEST_SUITE_P(Policies, PrivateLogFileTest,
                         ::testing::Values(LogFilePolicy::PRIVATE_ON_CREATE,
                                           LogFilePolicy::PRIVATE_DIRECTORY));

TEST_P(PrivateLogFileTest, CreationAndRotationStayPrivateWithoutChangingUmask) {
  Init();
  Check(directory_, DirectoryMode());
  Check(log_, 0600);
  // Exercise the production sink synchronously so rotation has completed
  // before inspecting files, without sleeps or asynchronous flush assumptions.
  spdlog::logger logger("rotation-test",
                        spdlog::default_logger()->sinks().front());
  for (int i = 0; i < 6; ++i) logger.info("{} {}", i, std::string(80, 'x'));
  logger.flush();
  Check(log_, 0600);
  Check(directory_ / "1.0.1.log", 0600);
  Check(directory_ / "1.0.2.log", 0600);
  EXPECT_EQ(umask(0), 0);
  auto output = root_ / "job.out";
  std::ofstream(output) << "job output";
  Check(output, 0666);
}

TEST_P(PrivateLogFileTest, ExistingLogsFollowPolicyOnReopenAndRotation) {
  ASSERT_TRUE(std::filesystem::create_directory(directory_));
  auto rotated = directory_ / "1.0.1.log";
  std::ofstream(log_) << "old log";
  std::ofstream(rotated) << "old rotated log";
  ASSERT_EQ(chmod(log_.c_str(), 0640), 0);
  ASSERT_EQ(chmod(rotated.c_str(), 0644), 0);
  ASSERT_EQ(chmod(directory_.c_str(), 0755), 0);
  uid_t owner = geteuid();
  gid_t group = getegid();
  if (geteuid() == 0) {
    owner = group = 65534;
    ASSERT_EQ(chown(log_.c_str(), owner, group), 0);
    ASSERT_EQ(chown(rotated.c_str(), owner, group), 0);
  }
  const bool repair = GetParam() == LogFilePolicy::PRIVATE_DIRECTORY;
  if (repair) {
    owner = geteuid();
    group = getegid();
  }
  for (int i = 0; i < 2; ++i) {
    Init();
    Check(directory_, DirectoryMode());
    Check(log_, repair ? 0600 : 0640, owner, group);
    Check(rotated, repair ? 0600 : 0644, owner, group);
    std::ifstream input(log_);
    EXPECT_EQ(std::string(std::istreambuf_iterator<char>(input), {}),
              "old log");
  }
  spdlog::logger logger("rotation-test",
                        spdlog::default_logger()->sinks().front());
  logger.info("{}", std::string(80, 'x'));
  logger.flush();
  Check(log_, 0600);
  Check(rotated, repair ? 0600 : 0640, owner, group);
  Check(directory_ / "1.0.2.log", repair ? 0600 : 0644, owner, group);
}

TEST_F(FilePermissionsTest, NonRootCreationAndRotationWithOwnerWriteMasked) {
  ASSERT_TRUE(std::filesystem::create_directory(directory_));
  if (geteuid() == 0) ASSERT_EQ(chown(directory_.c_str(), 65534, 65534), 0);

  EXPECT_EXIT(
      {
        if (geteuid() == 0 && (setgroups(0, nullptr) != 0 ||
                               setgid(65534) != 0 || setuid(65534) != 0))
          _exit(2);
        umask(0200);
        Init(LogFilePolicy::PRIVATE_ON_CREATE);
        Check(log_, 0600);
        spdlog::logger logger("rotation-test",
                              spdlog::default_logger()->sinks().front());
        for (int i = 0; i < 2; ++i)
          logger.info("{} {}", i, std::string(80, 'x'));
        logger.flush();
        Check(log_, 0600);
        Check(directory_ / "1.0.1.log", 0600);
        std::ifstream input(log_);
        const std::string contents(std::istreambuf_iterator<char>(input), {});
        EXPECT_NE(contents.find("1 " + std::string(80, 'x')),
                  std::string::npos);
        EXPECT_EQ(umask(0200), 0200);
        spdlog::shutdown();
        _exit(::testing::Test::HasFailure() ? 1 : 0);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST_P(PrivateLogFileTest, OrdinaryUserCannotReadLogEvenInServiceGroup) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root to test another UID";
  Init();
  const pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    if (setgroups(0, nullptr) != 0 || setuid(65534) != 0) _exit(2);
    int fd = open(log_.c_str(), O_RDONLY);
    _exit(fd == -1 && errno == EACCES ? 0 : 1);
  }
  int status{};
  ASSERT_EQ(waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);
}

TEST_P(PrivateLogFileTest, RejectsLinkedLogWithoutChangingTarget) {
  ASSERT_TRUE(std::filesystem::create_directory(directory_));
  auto other = root_ / "other";
  std::ofstream(other) << "unchanged";
  std::vector<std::filesystem::path> paths{log_};
  if (GetParam() == LogFilePolicy::PRIVATE_DIRECTORY)
    paths.emplace_back(directory_ / "1.0.1.log");
  for (const auto& path : paths) {
    SCOPED_TRACE(path.string());
    for (bool hard_link : {false, true}) {
      SCOPED_TRACE(hard_link ? "hard link" : "symbolic link");
      if (hard_link)
        std::filesystem::create_hard_link(other, path);
      else
        std::filesystem::create_symlink(other, path);
      EXPECT_THROW(Init(), spdlog::spdlog_ex);
      Check(other, 0666);
      EXPECT_TRUE(std::filesystem::remove(path));
    }
  }
}

TEST_F(FilePermissionsTest, RepairsExistingPrivateDirectoryOwnership) {
  ASSERT_TRUE(std::filesystem::create_directory(directory_));
  if (geteuid() == 0) ASSERT_EQ(chown(directory_.c_str(), 65534, 65534), 0);
  Init();
  Check(directory_, 0700);
}

TEST_F(FilePermissionsTest, PrivateFilesPreserveSharedDirectoryAndOtherFiles) {
  ASSERT_TRUE(std::filesystem::create_directory(directory_));
  ASSERT_EQ(chmod(directory_.c_str(), 0751), 0);
  auto other = directory_ / "1.0.notes.log";
  auto script = directory_ / "job.sh";
  std::ofstream(other) << "another file";
  std::ofstream(script) << "#!/bin/sh\nexit 0\n";
  ASSERT_EQ(chmod(script.c_str(), 0755), 0);
  Init(LogFilePolicy::PRIVATE_ON_CREATE);
  Check(directory_, 0751);
  Check(log_, 0600);
  Check(other, 0666);
  Check(script, 0755);
  if (geteuid() != 0) return;
  const pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    if (setgroups(0, nullptr) != 0 || setuid(65534) != 0) _exit(2);
    execl(script.c_str(), script.c_str(), nullptr);
    _exit(1);
  }
  int status{};
  ASSERT_EQ(waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);
}

TEST_F(FilePermissionsTest, RejectsLinkedDirectory) {
  auto other = root_ / "other-directory";
  ASSERT_TRUE(std::filesystem::create_directory(other));
  std::filesystem::create_directory_symlink(other, directory_);
  EXPECT_THROW(Init(), spdlog::spdlog_ex);
  Check(other, 0777);
}

TEST_F(FilePermissionsTest, OtherLoggersKeepExistingPermissionBehavior) {
  InitLogger(spdlog::level::info, log_, false, 64, 2);
  Check(log_, 0666);
}

TEST_F(FilePermissionsTest, ScriptDirectoryIsServiceOwnedAndTraversable) {
  ASSERT_TRUE(std::filesystem::create_directory(directory_));
  ASSERT_EQ(chmod(directory_.c_str(), 0777), 0);
  auto result = util::os::EnsureServiceDirectory(directory_, 0755);
  ASSERT_TRUE(result) << result.error().message();
  Check(directory_, 0755);
}

TEST_F(FilePermissionsTest, CreatesMissingAncestorsWithExplicitPermissions) {
  auto nested = root_ / "missing-parent" / "supervisor";
  auto result = util::os::EnsureServiceDirectory(nested, 0700);
  ASSERT_TRUE(result) << result.error().message();
  Check(root_ / "missing-parent", 0755);
  Check(nested, 0700);
}

TEST_F(FilePermissionsTest, AllowsTrustedAncestorSymlink) {
  auto real_parent = root_ / "real-parent";
  ASSERT_TRUE(std::filesystem::create_directory(real_parent));
  auto trusted_link = root_ / "trusted-link";
  std::filesystem::create_directory_symlink(real_parent, trusted_link);

  auto nested = trusted_link / "missing-parent" / "supervisor";
  auto result = util::os::EnsureServiceDirectory(nested, 0700);
  ASSERT_TRUE(result) << result.error().message();
  Check(real_parent / "missing-parent", 0755);
  Check(real_parent / "missing-parent" / "supervisor", 0700);
}

TEST_F(FilePermissionsTest, TrailingSlashDoesNotFollowLinkedDirectory) {
  auto target = root_ / "target";
  ASSERT_TRUE(std::filesystem::create_directory(target));
  ASSERT_EQ(chmod(target.c_str(), 0777), 0);
  auto link = root_ / "linked";
  std::filesystem::create_directory_symlink(target, link);

  auto result = util::os::EnsureServiceDirectory(link.string() + "/", 0700);
  ASSERT_FALSE(result);
  Check(target, 0777);
}

TEST_F(FilePermissionsTest,
       ServicePrivateDirAndFilePrimitivesEnforceModesTypesAndAtomicReplace) {
  auto dir = root_ / "private-state";
  ASSERT_TRUE(util::os::EnsureServiceDirectory(dir, 0700).has_value());
  {
    auto dir_fd = util::os::OpenServiceDirectoryFd(AT_FDCWD, dir.c_str(), true);
    ASSERT_TRUE(dir_fd.has_value()) << dir_fd.error().message();
    absl::Cleanup close_dir_fd = [fd = *dir_fd] { close(fd); };

    // Missing entry returns std::nullopt rather than an error.
    auto missing = util::os::ReadPrivateFileAt(*dir_fd, dir, "state.bin", 1024);
    ASSERT_TRUE(missing.has_value());
    EXPECT_FALSE(missing->has_value());

    // Atomic publish operates strictly via dir_fd (dir_path is diagnostic
    // only), creates a 0600 file, and replaces the inode without mutating an
    // already-open reader or leaving temp files.
    const auto diagnostic_path = root_ / "nonexistent-diagnostic-path";
    ASSERT_TRUE(util::os::WritePrivateFileAt(*dir_fd, diagnostic_path,
                                             "state.bin", "v1")
                    .has_value());
    Check(dir / "state.bin", 0600);
    const int old_fd =
        openat(*dir_fd, "state.bin", O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    ASSERT_GE(old_fd, 0);
    absl::Cleanup close_old_fd = [old_fd] { close(old_fd); };

    ASSERT_TRUE(util::os::WritePrivateFileAt(*dir_fd, diagnostic_path,
                                             "state.bin", "v2")
                    .has_value());
    EXPECT_EQ(std::distance(std::filesystem::directory_iterator(dir),
                            std::filesystem::directory_iterator{}),
              1);
    std::array<char, 8> old_buf{};
    const ssize_t old_n = pread(old_fd, old_buf.data(), old_buf.size(), 0);
    ASSERT_EQ(old_n, 2);
    EXPECT_EQ(std::string_view(old_buf.data(), static_cast<size_t>(old_n)),
              "v1");
    auto content = util::os::ReadPrivateFileAt(*dir_fd, dir, "state.bin", 1024);
    ASSERT_TRUE(content.has_value() && content->has_value());
    EXPECT_EQ(**content, "v2");

    // Multi-component or traversal file names are rejected even when the
    // nested parent directory and file exist, leaving them untouched.
    const auto sub_dir = dir / "sub";
    ASSERT_TRUE(std::filesystem::create_directory(sub_dir));
    const auto sub_file = sub_dir / "state";
    {
      std::ofstream out(sub_file);
      out << "existing";
      ASSERT_TRUE(out.good());
    }
    ASSERT_EQ(chmod(sub_file.c_str(), 0600), 0);
    EXPECT_FALSE(util::os::WritePrivateFileAt(*dir_fd, dir, "sub/state", "x")
                     .has_value());
    EXPECT_FALSE(
        util::os::WritePrivateFileAt(*dir_fd, dir, "..", "x").has_value());
    EXPECT_FALSE(util::os::ReadPrivateFileAt(*dir_fd, dir, "sub/state", 1024)
                     .has_value());
    EXPECT_FALSE(
        util::os::ReadPrivateFileAt(*dir_fd, dir, "", 1024).has_value());
    {
      std::ifstream in(sub_file);
      std::string kept;
      ASSERT_TRUE(static_cast<bool>(in >> kept));
      EXPECT_EQ(kept, "existing");
    }

    // Oversize, permissive (0644), symlinked, and non-regular (FIFO) files are
    // rejected without blocking.
    EXPECT_FALSE(
        util::os::ReadPrivateFileAt(*dir_fd, dir, "state.bin", 1).has_value());
    ASSERT_EQ(chmod((dir / "state.bin").c_str(), 0644), 0);
    EXPECT_FALSE(util::os::ReadPrivateFileAt(*dir_fd, dir, "state.bin", 1024)
                     .has_value());
    ASSERT_EQ(chmod((dir / "state.bin").c_str(), 0600), 0);

    std::filesystem::create_symlink(dir / "state.bin", dir / "state.link");
    EXPECT_FALSE(util::os::ReadPrivateFileAt(*dir_fd, dir, "state.link", 1024)
                     .has_value());

    const auto fifo = dir / "state.fifo";
    ASSERT_EQ(mkfifo(fifo.c_str(), 0600), 0);
    EXPECT_FALSE(util::os::ReadPrivateFileAt(*dir_fd, dir, "state.fifo", 1024)
                     .has_value());
  }

  // Permissive (0755) and symlinked directories (including trailing slash) fail
  // OpenServiceDirectoryFd.
  ASSERT_EQ(chmod(dir.c_str(), 0755), 0);
  EXPECT_FALSE(util::os::OpenServiceDirectoryFd(AT_FDCWD, dir.c_str(), true)
                   .has_value());
  ASSERT_EQ(chmod(dir.c_str(), 0700), 0);
  auto link = root_ / "private-link";
  std::filesystem::create_directory_symlink(dir, link);
  EXPECT_FALSE(util::os::OpenServiceDirectoryFd(AT_FDCWD, link.c_str(), true)
                   .has_value());
  EXPECT_FALSE(util::os::OpenServiceDirectoryFd(
                   AT_FDCWD, (link.string() + "/").c_str(), true)
                   .has_value());
  EXPECT_FALSE(
      util::os::OpenServiceDirectoryFd(AT_FDCWD, "", true).has_value());
  EXPECT_FALSE(
      util::os::OpenServiceDirectoryFd(AT_FDCWD, nullptr, true).has_value());
}

class CreateFoldersForFileExTest : public ::testing::Test {
 protected:
  void SetUp() override {
    old_umask_ = umask(0);
    std::string pattern = "/tmp/crane-create-folders-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    root_ = pattern;
    ASSERT_EQ(chmod(root_.c_str(), 0755), 0);
  }

  void TearDown() override {
    umask(old_umask_);
    if (!root_.empty()) {
      std::error_code ec;
      for (const auto& entry :
           std::filesystem::recursive_directory_iterator(root_, ec)) {
        if (entry.is_directory(ec)) {
          chmod(entry.path().c_str(), 0755);
        }
      }
      chmod(root_.c_str(), 0755);
      std::filesystem::remove_all(root_, ec);
    }
  }

  void CheckDir(const std::filesystem::path& path, mode_t permissions,
                uid_t owner, gid_t group) {
    struct stat st{};
    ASSERT_EQ(lstat(path.c_str(), &st), 0) << path;
    EXPECT_TRUE(S_ISDIR(st.st_mode)) << path;
    EXPECT_EQ(st.st_mode & 07777, permissions) << path;
    EXPECT_EQ(st.st_uid, owner) << path;
    EXPECT_EQ(st.st_gid, group) << path;
  }

  std::filesystem::path root_;

 private:
  mode_t old_umask_{};
};

TEST_F(CreateFoldersForFileExTest,
       CreatesNestedDirectoriesWithOwnerAndIsIdempotent) {
  const uid_t owner = geteuid() == 0 ? 65534 : geteuid();
  const gid_t group = geteuid() == 0 ? 65534 : getegid();
  const auto target_file = root_ / "nested" / "1.out" / "pod_config.pb";

  ASSERT_TRUE(
      util::os::CreateFoldersForFileEx(target_file, owner, group, 0700));
  CheckDir(root_, 0755, geteuid(), getegid());
  CheckDir(root_ / "nested", 0700, owner, group);
  CheckDir(root_ / "nested" / "1.out", 0700, owner, group);

  // Calling again on the same path succeeds without altering existing dirs.
  ASSERT_TRUE(util::os::CreateFoldersForFileEx(target_file, geteuid(),
                                               getegid(), 0755));
  CheckDir(root_ / "nested" / "1.out", 0700, owner, group);
}

TEST_F(CreateFoldersForFileExTest,
       ToleratesConcurrentCreationOfSharedDirectory) {
  constexpr int kThreads = 8;
  constexpr int kIterations = 50;
  const uid_t owner = geteuid() == 0 ? 65534 : geteuid();
  const gid_t group = geteuid() == 0 ? 65534 : getegid();

  std::barrier start_gate(kThreads);
  std::barrier end_gate(kThreads);
  std::atomic<int> failures{0};
  std::vector<std::thread> workers;
  workers.reserve(kThreads);

  for (int tid = 0; tid < kThreads; ++tid) {
    workers.emplace_back([&, tid]() {
      for (int iter = 0; iter < kIterations; ++iter) {
        const auto file_path = root_ / ("iter_" + std::to_string(iter)) /
                               "1.out" /
                               ("node_" + std::to_string(tid) + ".pb");
        start_gate.arrive_and_wait();
        if (!util::os::CreateFoldersForFileEx(file_path, owner, group, 0700)) {
          failures.fetch_add(1, std::memory_order_relaxed);
        }
        end_gate.arrive_and_wait();
      }
    });
  }

  for (auto& worker : workers) {
    worker.join();
  }

  EXPECT_EQ(failures.load(), 0);
  for (int iter = 0; iter < kIterations; ++iter) {
    CheckDir(root_ / ("iter_" + std::to_string(iter)) / "1.out", 0700, owner,
             group);
  }
}

TEST_F(CreateFoldersForFileExTest,
       RejectsExistingNonDirectoryAndDanglingSymlink) {
  const uid_t owner = geteuid();
  const gid_t group = getegid();

  const auto regular_file = root_ / "not_a_dir";
  std::ofstream(regular_file) << "content";
  EXPECT_FALSE(util::os::CreateFoldersForFileEx(regular_file / "child", owner,
                                                group, 0700));

  const auto dangling_link = root_ / "dangling";
  std::filesystem::create_symlink(root_ / "missing_target", dangling_link);
  EXPECT_FALSE(util::os::CreateFoldersForFileEx(dangling_link / "child", owner,
                                                group, 0700));
}

TEST_F(CreateFoldersForFileExTest,
       AllowsExistingSymlinkedAndReadOnlyAncestors) {
  const uid_t owner = geteuid();
  const gid_t group = getegid();

  const auto real_parent = root_ / "real_parent";
  ASSERT_TRUE(std::filesystem::create_directory(real_parent));
  const auto linked_parent = root_ / "linked_parent";
  std::filesystem::create_directory_symlink(real_parent, linked_parent);
  ASSERT_TRUE(util::os::CreateFoldersForFileEx(
      linked_parent / "1.out" / "pod_config.pb", owner, group, 0700));
  CheckDir(real_parent / "1.out", 0700, owner, group);

  // Verify an existing writable workspace under a read-only ancestor succeeds
  // even when mkdir on the read-only ancestor returns EEXIST/EACCES.
  const auto ro_parent = root_ / "ro_parent";
  const auto work_dir = ro_parent / "work";
  ASSERT_TRUE(std::filesystem::create_directories(work_dir));
  ASSERT_EQ(chmod(work_dir.c_str(), 0755), 0);
  ASSERT_EQ(chmod(ro_parent.c_str(), 0555), 0);
  if (geteuid() == 0) {
    ASSERT_EQ(chown(work_dir.c_str(), 65534, 65534), 0);
    EXPECT_EXIT(
        {
          if (setgroups(0, nullptr) != 0 || setgid(65534) != 0 ||
              setuid(65534) != 0)
            _exit(2);
          bool ok_inside = util::os::CreateFoldersForFileEx(
              work_dir / "1.out" / "pod_config.pb", 65534, 65534, 0700);
          bool fail_in_ro = util::os::CreateFoldersForFileEx(
              ro_parent / "new_dir" / "file", 65534, 65534, 0700);
          _exit(ok_inside && !fail_in_ro ? 0 : 1);
        },
        ::testing::ExitedWithCode(0), "");
    CheckDir(work_dir / "1.out", 0700, 65534, 65534);
  } else {
    EXPECT_TRUE(util::os::CreateFoldersForFileEx(
        work_dir / "1.out" / "pod_config.pb", owner, group, 0700));
    CheckDir(work_dir / "1.out", 0700, owner, group);
    EXPECT_FALSE(util::os::CreateFoldersForFileEx(
        ro_parent / "new_dir" / "file", owner, group, 0700));
  }
}
}  // namespace
