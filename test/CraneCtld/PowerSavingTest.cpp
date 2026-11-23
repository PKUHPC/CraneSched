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

#include <cstdlib>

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
  restored.Dispatch("n1", state);
  EXPECT_EQ(restored.Recent(Action::Resume, 159), 0);
  EXPECT_EQ(restored.Recent(Action::Suspend, 159), 1);
  EXPECT_EQ(restored.Recent(Action::Suspend, 160), 0);
}

}  // namespace
}  // namespace Ctld::power
