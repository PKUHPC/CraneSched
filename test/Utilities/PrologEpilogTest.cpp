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

#include <gtest/gtest.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <utility>
#include <vector>

#include "crane/PrologEpilogExecutor.h"

namespace {

using namespace std::chrono_literals;

class PrologEpilogSyncTest : public testing::Test {
 protected:
  void SetUp() override {
    std::string pattern =
        (std::filesystem::temp_directory_path() / "crane-prolog-XXXXXX")
            .string();
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    m_dir_ = pattern;
  }

  void TearDown() override {
    std::error_code ec;
    std::filesystem::remove_all(m_dir_, ec);
  }

  std::string Script(std::string_view name, std::string_view body) {
    auto path = m_dir_ / name;
    std::ofstream(path) << "#!/bin/sh\n" << body << '\n';
    std::filesystem::permissions(path, std::filesystem::perms::owner_all);
    return path.string();
  }

  RunPrologEpilogArgs Args(std::vector<std::string> scripts,
                           uint32_t timeout_sec = 3) {
    return {.scripts = std::move(scripts),
            .timeout_sec = timeout_sec,
            .run_uid = getuid(),
            .run_gid = getgid(),
            .output_size = 4096};
  }

  std::filesystem::path m_dir_;
};

class PrologEpilogRunnerTest : public PrologEpilogSyncTest,
                               public testing::WithParamInterface<bool> {
 protected:
  util::os::PrologEpilogResult Run(RunPrologEpilogArgs args) {
    if (!GetParam()) {
      auto result = util::os::RunPrologOrEpiLog(args);
      if (result) return {.ok = true, .output = *result};
      return {.exit_code = result.error().exit_code,
              .signal_num = result.error().signal_num};
    }

    std::promise<util::os::PrologEpilogResult> promise;
    auto future = promise.get_future();
    util::os::PrologEpilogExecutor executor(5ms);
    executor.Submit(std::move(args),
                    [&](auto result) { promise.set_value(std::move(result)); });
    return future.get();
  }
};

TEST_P(PrologEpilogRunnerTest, InheritsCallerCgroup) {
  std::ifstream cgroup_file("/proc/self/cgroup");
  ASSERT_TRUE(cgroup_file.is_open());
  std::string caller_cgroup{std::istreambuf_iterator<char>(cgroup_file),
                            std::istreambuf_iterator<char>()};
  auto args = Args({Script("cgroup.sh", "exec /bin/cat /proc/self/cgroup")});

  auto result = Run(std::move(args));

  ASSERT_TRUE(result.ok);
  EXPECT_EQ(result.output, caller_cgroup);
}

INSTANTIATE_TEST_SUITE_P(Runners, PrologEpilogRunnerTest, testing::Bool(),
                         [](const testing::TestParamInfo<bool>& info) {
                           return info.param ? "Async" : "Sync";
                         });

TEST_F(PrologEpilogSyncTest, OutputPipeTimeoutAndAggregateBudgetContracts) {
  // Default shared caller (e.g. TaskProlog) preserves valid output written by a
  // background writer within the configured timeout after the main script exits
  // 0.
  {
    auto args =
        Args({Script("delayed_out.sh",
                     "(/bin/sleep 0.4; echo 'export FINISHED=yes') &\nexit 0")},
             2);
    auto res = util::os::RunPrologOrEpiLog(args);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(*res, "export FINISHED=yes\n");
  }

  // Default caller fails as timeout when a descendant holds stdout past budget.
  {
    auto args = Args(
        {Script("pipe_to.sh", "/usr/bin/setsid /bin/sleep 2 &\nexit 0")}, 1);
    auto res = util::os::RunPrologOrEpiLog(args);
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error().kind, PrologEpilogFailureKind::kTimedOut);
  }

  // Node Epilog short pipe flush grace: clean exit 0 + lingering pipe on script
  // 1 closes quickly and lets script 2 complete within the remaining budget.
  {
    const auto second_marker = m_dir_ / "second_ran.marker";
    const auto second = Script(
        "second_ok.sh", "echo ran > '" + second_marker.string() + "'\nexit 0");
    auto args =
        Args({Script("first_pipe.sh", "/usr/bin/setsid /bin/sleep 2 &\nexit 0"),
              second},
             3);
    args.decide_from_reaped_status_on_pipe_timeout = true;
    const auto t0 = std::chrono::steady_clock::now();
    auto res = util::os::RunPrologOrEpiLog(args);
    ASSERT_TRUE(res.has_value());
    EXPECT_LT(std::chrono::steady_clock::now() - t0, 1500ms);
    EXPECT_TRUE(std::filesystem::exists(second_marker));
  }

  // Multi-script aggregate budget skips launching the second script when the
  // first script actually times out.
  {
    const auto second_marker = m_dir_ / "second_skipped.marker";
    const auto first = Script("first_to.sh", "exec /bin/sleep 30");
    const auto second =
        Script("second_skip.sh",
               "echo ran > '" + second_marker.string() + "'\nexit 0");
    auto args = Args({first, second}, 1);
    args.decide_from_reaped_status_on_pipe_timeout = true;
    auto res = util::os::RunPrologOrEpiLog(args);
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error().kind, PrologEpilogFailureKind::kTimedOut);
    EXPECT_EQ(res.error().failed_script, first);
    EXPECT_FALSE(std::filesystem::exists(second_marker));
  }

  // Continuous stdout writer past output_size still respects deadline.
  const auto t0 = std::chrono::steady_clock::now();
  auto flood_res = util::os::RunPrologOrEpiLog(Args(
      {Script("flood.sh", "while true; do echo xxxxxxxxxxxxxxxx; done")}, 1));
  ASSERT_FALSE(flood_res.has_value());
  EXPECT_EQ(flood_res.error().kind, PrologEpilogFailureKind::kTimedOut);
  EXPECT_LT(std::chrono::steady_clock::now() - t0, 3000ms);
}

TEST(ChildExitWatcherTest, IdentityBindingNoexceptDetachAndLostOwnership) {
  static_assert(noexcept(std::declval<ChildExitWatcher&>().DetachAll()));
  ChildExitWatcher watcher;
  auto h1 = watcher.Watch(12345);
  EXPECT_TRUE(watcher.TryDeliver(12345, 0));
  auto h2 = watcher.Watch(12345);
  EXPECT_FALSE(watcher.SignalWatched(h1, /*reaper_active=*/true, 0, false));
  EXPECT_TRUE(watcher.SignalWatched(h2, /*reaper_active=*/true, 0, false));
  watcher.DetachAll();
  bool detached = false;
  EXPECT_FALSE(h2->TryTakeStatus(nullptr, &detached));
  EXPECT_TRUE(detached);
  EXPECT_TRUE(watcher.SignalWatched(h2, /*reaper_active=*/false, 0, false));
  h2->MarkReapedDirectly();
  int reaped_status = 42;
  detached = true;
  EXPECT_FALSE(h2->TryTakeStatus(&reaped_status, &detached));
  EXPECT_FALSE(detached);
  EXPECT_EQ(reaped_status, 42);
  EXPECT_FALSE(watcher.SignalWatched(h2, /*reaper_active=*/false, 0, false));
}

}  // namespace
