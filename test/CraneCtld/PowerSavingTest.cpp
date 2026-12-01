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
#include <sys/stat.h>

#include <chrono>
#include <cstdlib>
#include <fstream>
#include <future>
#include <nlohmann/json.hpp>

#include "Node/PowerActionDriver.h"
#include "Node/PowerSaving.h"
#include "Node/PowerSavingStore.h"

namespace Ctld::power {
namespace {

TEST(PowerSaving, SuspendsAnEligibleNodeAtItsIdleDeadline) {
  Policy policy{.suspend_time = 10};
  Observation node{.can_suspend = true, .idle_since = 100};
  State state;
  EXPECT_EQ(Advance(state, {}, node, 110, true, true).phase, Phase::Ready);
  EXPECT_EQ(Advance(state, policy, node, 109, true, true).phase, Phase::Ready);
  EXPECT_EQ(Advance(state, policy, {}, 110, true, true).phase, Phase::Ready);
  state = Advance(state, policy, node, 110, true, true);
  EXPECT_EQ(state.phase, Phase::Suspending);
  EXPECT_EQ(state.action, Action::Suspend);
  EXPECT_EQ(Advance(state, policy, {}, 139, true, true).phase,
            Phase::Suspending);
  EXPECT_EQ(Advance(state, policy, {}, 140, true, true).phase, Phase::Off);
}

TEST(PowerSaving, RequiresANewBootBeforeAcceptingAResume) {
  Policy policy{.resume_timeout = 60};
  State state{.phase = Phase::Off, .boot_time = 100};
  Observation node{.has_demand = true};

  state = Advance(state, policy, node, 200, true, true);
  EXPECT_EQ(state.phase, Phase::Resuming);
  EXPECT_EQ(state.action, Action::Resume);
  EXPECT_FALSE(AcceptRegistration(state, 100, 201));
  EXPECT_TRUE(AcceptRegistration(state, 201, 202));
  EXPECT_EQ(state.phase, Phase::Ready);
  EXPECT_EQ(state.boot_time, 201);
}

TEST(PowerSaving, FailsAResumeWhenTheRegistrationDeadlineExpires) {
  Policy policy{.resume_timeout = 20};
  State state{.phase = Phase::Off};
  state = Advance(state, policy, {.has_demand = true}, 200, true, true);
  state = Advance(state, policy, {}, 219, true, true);
  EXPECT_EQ(state.phase, Phase::Resuming);
  EXPECT_FALSE(AcceptRegistration(state, 201, 220));
  state = Advance(state, policy, {}, 220, true, true);
  EXPECT_EQ(state.phase, Phase::Failed);
  EXPECT_EQ(state.action, Action::ResumeFailed);
  EXPECT_FALSE(AcceptRegistration(state, 201, 221));
}

TEST(PowerSaving, DefersDispatchWhenRateBudgetIsExhausted) {
  Policy policy{.suspend_time = 0};
  Observation node{.can_suspend = true, .idle_since = 50};
  State state;
  state = Advance(state, policy, node, 50, true, true);
  EXPECT_EQ(state.action, Action::Suspend);
  EXPECT_EQ(Advance(State{}, policy, node, 51, false, true).phase,
            Phase::Ready);
  EXPECT_EQ(Advance(State{}, policy, node, 51, true, true).phase,
            Phase::Suspending);
}

TEST(PowerSaving, WithdrawsPendingResumeWhenTheAllocationIsReleased) {
  State state{.phase = Phase::Off};
  state = Advance(state, {}, {.has_demand = true}, 100, true, false);
  EXPECT_EQ(state.phase, Phase::ResumeRequested);
  EXPECT_FALSE(state.action);
  EXPECT_EQ(Advance(state, {}, {}, 101, true, true).phase, Phase::Off);
}

class PowerSavingStoreTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto pattern =
        (std::filesystem::temp_directory_path() / "power-saving-XXXXXX")
            .string();
    ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
    directory_ = pattern;
  }

  void TearDown() override {
    if (!directory_.empty()) std::filesystem::remove_all(directory_);
  }

  std::filesystem::path directory_;
};

TEST_F(PowerSavingStoreTest, RestoresStateAndCountsEachDispatchOnce) {
  Policy policy{.suspend_time = 0, .suspend_timeout = 5};
  auto state = Advance({}, policy, {.can_suspend = true}, 100, true, true);
  {
    Store store(directory_);
    store.Save("n1", state);
    store.Dispatch("n1", state);
    store.Dispatch("n1", state);
    EXPECT_EQ(store.Recent(Action::Suspend, 101), 1);
  }

  Store restored(directory_);
  EXPECT_EQ(restored.Load("n1"), state);
  EXPECT_FALSE(restored.Dispatch("n1", state));
  EXPECT_EQ(restored.Recent(Action::Resume, 159), 0);
  EXPECT_EQ(restored.Recent(Action::Suspend, 159), 1);
  EXPECT_EQ(restored.Recent(Action::Suspend, 160), 0);
}

TEST(PowerSaving, ManualControlAndAliveSuspendTimeoutGuard) {
  Policy policy{.suspend_time = -1,
                .suspend_timeout = 10,
                .resume_timeout = 30};

  // Manual power-off bypasses disabled SuspendTime, but waits for jobs to
  // drain.
  State state;
  EXPECT_EQ(Advance(state, policy, {.has_jobs = true, .manual_power_off = true},
                    100, true, true)
                .phase,
            Phase::Ready);
  state = Advance(state, policy, {.has_jobs = false, .manual_power_off = true},
                  100, true, true);
  EXPECT_EQ(state.phase, Phase::Suspending);
  EXPECT_EQ(state.action, Action::Suspend);

  // If craned is still alive when SuspendTimeout expires, enter Failed instead
  // of silently transitioning to Off.
  auto stuck = Advance(state, policy, {.alive = true}, 110, true, true);
  EXPECT_EQ(stuck.phase, Phase::Failed);
  EXPECT_EQ(stuck.failure_kind, FailureKind::SuspendStillAlive);

  // If craned disconnected before SuspendTimeout, enter Off cleanly.
  state = Advance(state, policy, {.alive = false}, 110, true, true);
  EXPECT_EQ(state.phase, Phase::Off);

  // Manual power-on wakes Off node even without job demand.
  state = Advance(state, policy, {.manual_power_on = true}, 120, true, true);
  EXPECT_EQ(state.phase, Phase::Resuming);
  EXPECT_EQ(state.action, Action::Resume);

  // Fail-fast on ResumeProgram error transitions Resuming -> Failed.
  EXPECT_TRUE(FailResumeEarly(state, 125));
  EXPECT_EQ(state.phase, Phase::Failed);
  EXPECT_EQ(state.failure_kind, FailureKind::ResumeProgramFailed);
  EXPECT_EQ(state.action, Action::ResumeFailed);
}

TEST_F(PowerSavingStoreTest, ReadsV1AndPersistsV2ControlFlags) {
  {
    Store store(directory_);
    std::ofstream v1(directory_ / "state" / "6e31");
    v1 << "1 2 100 0 3 200 0\n";
  }
  {
    Store store(directory_);
    auto loaded = store.Load("n1");
    EXPECT_EQ(loaded.phase, Phase::Off);
    EXPECT_EQ(loaded.boot_time, 100);
    EXPECT_EQ(loaded.sequence, 3u);
    EXPECT_EQ(loaded.control_flags, 0u);
    EXPECT_EQ(loaded.failure_kind, FailureKind::None);

    loaded.control_flags = 0x5u;
    loaded.failure_kind = FailureKind::SuspendStillAlive;
    store.Save("n1", loaded);
  }
  Store reloaded(directory_);
  auto v2 = reloaded.Load("n1");
  EXPECT_EQ(v2.control_flags, 0x5u);
  EXPECT_EQ(v2.failure_kind, FailureKind::SuspendStillAlive);
}

TEST_F(PowerSavingStoreTest, HostListFormattingValidationAndProbeParsing) {
  EXPECT_EQ(FormatHostList({"crnd3", "crnd1", "crnd2", "crnd2"}), "crnd[1-3]");
  EXPECT_EQ(FormatHostList({"node01", "node02", "node04", "node05", "misc"}),
            "node[01-02,04-05],misc");
  EXPECT_EQ(FormatHostList({"single"}), "single");

  auto script = directory_ / "prog.sh";
  {
    std::ofstream out(script);
    out << "#!/bin/sh\nexit 0\n";
  }
  std::string err;
  chmod(script.c_str(), 0644);
  EXPECT_FALSE(ValidatePowerProgram(script.string(), &err));
  chmod(script.c_str(), 0775);
  EXPECT_FALSE(ValidatePowerProgram(script.string(), &err));
  chmod(script.c_str(), 0755);
  EXPECT_TRUE(ValidatePowerProgram(script.string(), &err));
  EXPECT_FALSE(ValidatePowerProgram("relative/prog.sh", &err));

  auto parsed =
      ParseProbeOutput("# comment\ncrnd1 on\ncrnd2 OFF\ncrnd3 unknown\n");
  EXPECT_EQ(parsed.at("crnd1"), ProbeState::On);
  EXPECT_EQ(parsed.at("crnd2"), ProbeState::Off);
  EXPECT_EQ(parsed.at("crnd3"), ProbeState::Unknown);
}

TEST_F(PowerSavingStoreTest, ProgramDriverExecutesScriptsAndResumeFile) {
  auto record = directory_ / "resume_capture.txt";
  auto resume_script = directory_ / "resume.sh";
  auto probe_script = directory_ / "probe.sh";
  {
    std::ofstream out(resume_script);
    out << "#!/bin/sh\n"
        << "printf 'ARG=%s\\nACTION=%s\\nCONF=%s\\n' \"$1\" "
           "\"$CRANE_POWER_ACTION\" \"$CRANE_CONF\" > "
        << record.string() << "\n"
        << "cat \"$CRANE_RESUME_FILE\" >> " << record.string() << "\n"
        << "exit 0\n";
  }
  chmod(resume_script.c_str(), 0755);
  {
    std::ofstream out(probe_script);
    out << "#!/bin/sh\n"
        << "echo 'diag noise' >&2\n"
        << "printf 'crnd1 on\\ncrnd2 off\\n'\n";
  }
  chmod(probe_script.c_str(), 0755);

  std::promise<ActionOutcome> outcome_promise;
  auto outcome_future = outcome_promise.get_future();

  ProgramConfig cfg{
      .suspend_program = resume_script.string(),
      .resume_program = resume_script.string(),
      .probe_program = probe_script.string(),
      .config_file = "/etc/crane/config.yaml",
      .state_dir = directory_,
      .program_timeout = 10,
      .batch_dispatch = true,
  };
  ProgramDriver driver(cfg, [&](ActionOutcome outcome) {
    outcome_promise.set_value(std::move(outcome));
  });

  State s1{.phase = Phase::Resuming, .sequence = 1, .action = Action::Resume};
  State s2{.phase = Phase::Resuming, .sequence = 2, .action = Action::Resume};
  ResumeJobContext job{.job_id = 42,
                       .partition = "CPU",
                       .nodes_alloc = "crnd[1-2]"};
  driver.Dispatch(
      {DispatchItem{"crnd1", s1, {job}}, DispatchItem{"crnd2", s2, {job}}});

  ASSERT_EQ(outcome_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  auto outcome = outcome_future.get();
  EXPECT_TRUE(outcome.ok);
  EXPECT_EQ(outcome.targets.size(), 2u);

  std::ifstream cap(record);
  std::string line1, line2, line3, json_line;
  ASSERT_TRUE(std::getline(cap, line1));
  ASSERT_TRUE(std::getline(cap, line2));
  ASSERT_TRUE(std::getline(cap, line3));
  ASSERT_TRUE(std::getline(cap, json_line));
  EXPECT_EQ(line1, "ARG=crnd[1-2]");
  EXPECT_EQ(line2, "ACTION=resume");
  EXPECT_EQ(line3, "CONF=/etc/crane/config.yaml");
  auto parsed_json = nlohmann::json::parse(json_line);
  EXPECT_EQ(parsed_json["all_nodes_resume"], "crnd[1-2]");
  ASSERT_EQ(parsed_json["jobs"].size(), 1u);
  EXPECT_EQ(parsed_json["jobs"][0]["job_id"], 42);
  EXPECT_EQ(parsed_json["jobs"][0]["nodes_resume"], "crnd[1-2]");

  // Temporary CRANE_RESUME_FILE must be cleaned up after script completion.
  size_t remaining_tmp = 0;
  for (const auto& _ :
       std::filesystem::directory_iterator(directory_ / "tmp")) {
    ++remaining_tmp;
  }
  EXPECT_EQ(remaining_tmp, 0u);

  // ProbeProgram separates stdout from stderr cleanly.
  std::promise<std::pair<bool, std::unordered_map<std::string, ProbeState>>>
      probe_promise;
  auto probe_future = probe_promise.get_future();
  driver.Probe({"crnd1", "crnd2"},
               [&](bool ok, std::unordered_map<std::string, ProbeState> res) {
                 probe_promise.set_value({ok, std::move(res)});
               });
  ASSERT_EQ(probe_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  auto [probe_ok, probe_states] = probe_future.get();
  EXPECT_TRUE(probe_ok);
  EXPECT_EQ(probe_states.at("crnd1"), ProbeState::On);
  EXPECT_EQ(probe_states.at("crnd2"), ProbeState::Off);

  driver.Shutdown();
}

}  // namespace
}  // namespace Ctld::power
