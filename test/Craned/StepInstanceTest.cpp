// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "../../src/Craned/Core/StepInstance.h"
// Precompiled header comes first via StepInstance.h.

#include <gtest/gtest.h>

namespace Craned {
namespace {

crane::grpc::StepToD MakeStepSpec(step_id_t step_id,
                                  crane::grpc::StepType type) {
  crane::grpc::StepToD spec;
  spec.set_job_id(42);
  spec.set_step_id(step_id);
  spec.set_step_type(type);
  spec.set_type(crane::grpc::Batch);
  return spec;
}

StepInstance::PendingTerminalStatus MakeTerminal(StepStatus status,
                                                 uint32_t exit_code,
                                                 std::string reason) {
  return StepInstance::PendingTerminalStatus{
      .final_status = status,
      .exit_code = exit_code,
      .reason = std::move(reason),
      .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime()};
}

enum class StepState {
  Initializing,
  Configuring,
  Starting,
  Running,
  Completing,
  Cleaning,
};

std::unique_ptr<StepInstance> MakeStep(StepState state, bool is_daemon) {
  const auto spec =
      MakeStepSpec(is_daemon ? kDaemonStepId : 1,
                   is_daemon ? crane::grpc::DAEMON : crane::grpc::COMMON);
  switch (state) {
  case StepState::Initializing:
    return std::make_unique<StepInstance>(spec);
  case StepState::Configuring:
    return std::make_unique<StepInstance>(spec, 1001, StepStatus::Configuring,
                                          nullptr);
  case StepState::Starting:
    return std::make_unique<StepInstance>(spec, 1001, StepStatus::Starting,
                                          nullptr);
  case StepState::Running:
    return std::make_unique<StepInstance>(spec, 1001, StepStatus::Running,
                                          nullptr);
  case StepState::Completing:
    return std::make_unique<StepInstance>(spec, 1001, StepStatus::Completing,
                                          nullptr);
  case StepState::Cleaning: {
    auto step = std::make_unique<StepInstance>(spec, 1001,
                                               StepStatus::Completing, nullptr);
    step->BeginCleaning();
    EXPECT_TRUE(step->IsCleaning());
    return step;
  }
  }
  std::unreachable();
}

void ExpectState(const StepInstance& step, StepState expected) {
  switch (expected) {
  case StepState::Initializing:
    EXPECT_TRUE(step.IsInitializing());
    EXPECT_FALSE(step.IsCleaning());
    return;
  case StepState::Configuring:
    EXPECT_TRUE(step.IsConfiguring());
    EXPECT_EQ(step.Status(), StepStatus::Configuring);
    return;
  case StepState::Starting:
    EXPECT_FALSE(step.IsInitializing());
    EXPECT_EQ(step.Status(), StepStatus::Starting);
    return;
  case StepState::Running:
    EXPECT_FALSE(step.IsInitializing());
    EXPECT_EQ(step.Status(), StepStatus::Running);
    return;
  case StepState::Completing:
    EXPECT_TRUE(step.IsCompletingOrCleaning());
    EXPECT_FALSE(step.IsCleaning());
    EXPECT_EQ(step.Status(), StepStatus::Completing);
    return;
  case StepState::Cleaning:
    EXPECT_TRUE(step.IsCleaning());
    EXPECT_EQ(step.Status(), StepStatus::Completing);
    return;
  }
}

void ExpectResolved(const StepInstance& step, StepStatus status,
                    uint32_t exit_code,
                    std::optional<std::string_view> reason = std::nullopt) {
  const auto resolved = step.ResolveFinalTerminalStatus();
  ASSERT_TRUE(resolved.has_value());
  EXPECT_EQ(resolved->final_status, status);
  EXPECT_EQ(resolved->exit_code, exit_code);
  if (reason.has_value()) EXPECT_EQ(resolved->reason, *reason);
}

TEST(StepInstanceTest, DefaultAndRecoveredConstruction) {
  StepInstance fresh(MakeStepSpec(1, crane::grpc::COMMON));
  ExpectState(fresh, StepState::Initializing);
  EXPECT_EQ(fresh.Status(), StepStatus::Configuring);
  EXPECT_FALSE(fresh.HasSupervisor());
  EXPECT_FALSE(fresh.CanExecute());

  // Recovered Configuring step has no worker and must not block in
  // Initializing.
  StepInstance recovered_configuring(
      MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON), 199,
      StepStatus::Configuring, nullptr);
  ExpectState(recovered_configuring, StepState::Configuring);

  StepInstance recovered_starting(MakeStepSpec(1, crane::grpc::COMMON), 200,
                                  StepStatus::Starting, nullptr);
  ExpectState(recovered_starting, StepState::Starting);
  EXPECT_TRUE(recovered_starting.HasSupervisor());
  EXPECT_TRUE(recovered_starting.CanExecute());

  StepInstance recovered_daemon(
      MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON), 201,
      StepStatus::Starting, nullptr, true);
  ExpectState(recovered_daemon, StepState::Running);
  EXPECT_TRUE(recovered_daemon.IsTerminationStarted());

  // Recovered terminal status is held as a replaceable non-authoritative
  // fallback: authoritative failure replaces it, bogus Completed promotes the
  // recovered failure without downgrading, and a timeout fallback cannot
  // overwrite it.
  StepInstance recovered_failed(
      MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON), 202, StepStatus::Failed,
      nullptr);
  ExpectState(recovered_failed, StepState::Completing);
  EXPECT_EQ(recovered_failed.SyncStatus(), StepStatus::Failed);
  EXPECT_FALSE(recovered_failed.HasAuthoritativeTerminal());
  ExpectResolved(recovered_failed, StepStatus::Failed, 1U);
  recovered_failed.RecordTerminalStatus(
      MakeTerminal(StepStatus::Failed, 137, "oom kill"));
  EXPECT_TRUE(recovered_failed.HasAuthoritativeTerminal());
  ExpectResolved(recovered_failed, StepStatus::Failed, 137U, "oom kill");
  EXPECT_EQ(recovered_failed.SyncStatus(), StepStatus::Failed);

  StepInstance recovered_failed_downgrade(
      MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON), 203, StepStatus::Failed,
      nullptr);
  recovered_failed_downgrade.RecordTerminalStatus(
      MakeTerminal(StepStatus::Completed, 0, "shutdown"));
  EXPECT_TRUE(recovered_failed_downgrade.HasAuthoritativeTerminal());
  ExpectResolved(recovered_failed_downgrade, StepStatus::Failed, 1U);
  EXPECT_EQ(recovered_failed_downgrade.SyncStatus(), StepStatus::Failed);

  StepInstance recovered_completed(MakeStepSpec(2, crane::grpc::COMMON), 204,
                                   StepStatus::Completed, nullptr);
  EXPECT_EQ(recovered_completed.SyncStatus(), StepStatus::Completed);
  EXPECT_FALSE(recovered_completed.HasAuthoritativeTerminal());
  recovered_completed.RecordFallbackTerminalStatus(
      MakeTerminal(StepStatus::Failed, ExitCode::EC_RPC_ERR, "timeout"));
  ExpectResolved(recovered_completed, StepStatus::Completed, 0U);

  // Ordinary non-recovered Completing steps still sync as Completing so Ctld
  // drives the normal Completing -> FreeSteps -> terminal handshake.
  auto ordinary_completing = MakeStep(StepState::Completing, false);
  ordinary_completing->RecordTerminalStatus(
      MakeTerminal(StepStatus::Failed, 7, "ordinary failure"));
  EXPECT_EQ(ordinary_completing->Status(), StepStatus::Completing);
  EXPECT_EQ(ordinary_completing->SyncStatus(), StepStatus::Completing);
}

TEST(StepInstanceTest, StatusTransitionMatrixRejectsBackwardAndInvalidUpdates) {
  struct Case {
    const char* name;
    bool is_daemon;
    StepState initial;
    StepStatus incoming;
    bool expected_accepted;
    StepState expected_state;
  };

  const Case cases[] = {
      {"invalid_in_init", false, StepState::Initializing, StepStatus::Pending,
       false, StepState::Initializing},
      {"unknown_wire_enum_rejected", false, StepState::Running,
       static_cast<StepStatus>(999), false, StepState::Running},

      {"common_starting_in_init", false, StepState::Initializing,
       StepStatus::Starting, true, StepState::Initializing},
      {"common_running_in_init_rejected", false, StepState::Initializing,
       StepStatus::Running, false, StepState::Initializing},
      {"daemon_starting_in_init_rejected", true, StepState::Initializing,
       StepStatus::Starting, false, StepState::Initializing},
      {"daemon_running_in_init", true, StepState::Initializing,
       StepStatus::Running, true, StepState::Initializing},
      {"completing_in_init_waits_for_join", false, StepState::Initializing,
       StepStatus::Completing, true, StepState::Initializing},

      {"common_configuring_to_starting", false, StepState::Configuring,
       StepStatus::Starting, true, StepState::Starting},
      {"common_configuring_rejects_running", false, StepState::Configuring,
       StepStatus::Running, false, StepState::Configuring},
      {"daemon_configuring_to_running", true, StepState::Configuring,
       StepStatus::Running, true, StepState::Running},
      {"daemon_configuring_rejects_starting", true, StepState::Configuring,
       StepStatus::Starting, false, StepState::Configuring},
      {"configuring_to_completing", false, StepState::Configuring,
       StepStatus::Completing, true, StepState::Completing},

      {"starting_to_running", false, StepState::Starting, StepStatus::Running,
       true, StepState::Running},
      {"starting_to_completing", false, StepState::Starting,
       StepStatus::Completing, true, StepState::Completing},
      {"running_to_completing", false, StepState::Running,
       StepStatus::Completing, true, StepState::Completing},
      {"running_to_failed_enters_completing", false, StepState::Running,
       StepStatus::Failed, true, StepState::Completing},

      {"running_rejects_starting", false, StepState::Running,
       StepStatus::Starting, false, StepState::Running},
      {"completing_rejects_starting", false, StepState::Completing,
       StepStatus::Starting, false, StepState::Completing},
      {"completing_rejects_running", false, StepState::Completing,
       StepStatus::Running, false, StepState::Completing},
      {"cleaning_rejects_running", false, StepState::Cleaning,
       StepStatus::Running, false, StepState::Cleaning},
      {"cleaning_keeps_cleaning_on_terminal", false, StepState::Cleaning,
       StepStatus::Completed, true, StepState::Cleaning},
  };

  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    auto step = MakeStep(c.initial, c.is_daemon);
    EXPECT_EQ(step->ApplyStatusUpdate(c.incoming), c.expected_accepted);
    ExpectState(*step, c.expected_state);
  }
}

TEST(StepInstanceTest, InitializingRejectsLateReadyStatusAfterCompleting) {
  StepInstance common(MakeStepSpec(1, crane::grpc::COMMON));
  EXPECT_TRUE(common.ApplyStatusUpdate(StepStatus::Completing));
  EXPECT_FALSE(common.ApplyStatusUpdate(StepStatus::Starting));
  common.CompleteInitialization();
  ExpectState(common, StepState::Completing);

  StepInstance daemon(MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON));
  EXPECT_TRUE(daemon.ApplyStatusUpdate(StepStatus::Completing));
  EXPECT_FALSE(daemon.ApplyStatusUpdate(StepStatus::Running));
  daemon.CompleteInitialization();
  ExpectState(daemon, StepState::Completing);
}

TEST(StepInstanceTest, CompleteInitializationAdvancesAccordingToSpawnOutcome) {
  struct Case {
    const char* name;
    bool is_daemon;
    pid_t pid;
    std::optional<StepStatus> init_update;
    bool record_failure;
    StepState expected;
  };
  const Case cases[] = {
      {"common_no_readiness", false, 300, std::nullopt, false,
       StepState::Configuring},
      {"daemon_no_readiness", true, 301, std::nullopt, false,
       StepState::Configuring},
      {"common_starting_in_init", false, 302, StepStatus::Starting, false,
       StepState::Starting},
      {"daemon_running_in_init", true, 303, StepStatus::Running, false,
       StepState::Running},
      {"no_supervisor_enters_completing", false, 0, StepStatus::Starting, false,
       StepState::Completing},
      {"init_failed_enters_completing", false, 304, StepStatus::Completing,
       true, StepState::Completing},
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    StepInstance step(
        MakeStepSpec(c.is_daemon ? kDaemonStepId : 1,
                     c.is_daemon ? crane::grpc::DAEMON : crane::grpc::COMMON));
    step.supv_pid = c.pid;
    if (c.init_update) {
      EXPECT_TRUE(step.ApplyStatusUpdate(*c.init_update));
      EXPECT_TRUE(step.IsInitializing());
      EXPECT_EQ(step.Status(), *c.init_update);
    }
    if (c.record_failure) {
      step.RecordTerminalStatus(
          MakeTerminal(StepStatus::Failed, ExitCode::EC_PROLOG_ERR, "prolog"));
    }
    step.CompleteInitialization();
    ExpectState(step, c.expected);
  }
}

TEST(StepInstanceTest, CanExecuteAndCancelPrecedence) {
  auto freed = MakeStep(StepState::Starting, false);
  EXPECT_TRUE(freed->CanExecute());
  freed->RequestFree();
  EXPECT_FALSE(freed->CanExecute());

  // RequestCancel upgrades NORMAL_COMPLETION -> FRONTEND_DISCONNECT ->
  // USER_CANCEL/PREEMPT, never downgrades, and blocks CanExecute.
  auto step = MakeStep(StepState::Starting, false);
  step->RequestCancel(crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  EXPECT_FALSE(step->HasNonNormalCancel());
  EXPECT_FALSE(step->CanExecute());
  EXPECT_TRUE(step->IsTerminationStarted());
  step->RequestCancel(crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
  EXPECT_EQ(step->CancelSource(),
            crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
  step->RequestCancel(crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  EXPECT_EQ(step->CancelSource(),
            crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
  step->RequestCancel(crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  step->RequestCancel(crane::grpc::TERMINATE_SOURCE_PREEMPT);
  EXPECT_EQ(step->CancelSource(), crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_TRUE(step->HasNonNormalCancel());

  auto daemon = MakeStep(StepState::Running, true);
  daemon->RequestCancel(crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_FALSE(daemon->IsTerminationStarted());
  EXPECT_FALSE(daemon->UsesKillWaitOnFree());

  // UsesKillWaitOnFree aligns with TaskManager KillWait causes.
  auto running = MakeStep(StepState::Running, false);
  EXPECT_FALSE(running->UsesKillWaitOnFree());
  running->RequestCancel(crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
  EXPECT_FALSE(running->UsesKillWaitOnFree());
  running->RequestCancel(crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_TRUE(running->UsesKillWaitOnFree());
  EXPECT_EQ(running->EffectiveTerminateSource(),
            crane::grpc::TERMINATE_SOURCE_USER_CANCEL);

  // Once Supervisor has confirmed a KillWait termination (e.g. local timeout
  // or recovery), a weaker disconnect cancel must not discard KillWait grace.
  auto in_kill_wait = MakeStep(StepState::Running, false);
  in_kill_wait->MarkTerminationStarted();
  EXPECT_TRUE(in_kill_wait->UsesKillWaitOnFree());
  in_kill_wait->RequestCancel(
      crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
  EXPECT_TRUE(in_kill_wait->UsesKillWaitOnFree());

  auto starting = MakeStep(StepState::Starting, false);
  starting->RequestCancel(crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_FALSE(starting->UsesKillWaitOnFree());

  // OwnsUnreapedSupervisorPid rejects unspawned, reaped, and recovered steps.
  StepInstance owned(MakeStepSpec(7, crane::grpc::COMMON));
  EXPECT_FALSE(owned.OwnsUnreapedSupervisorPid(0));
  owned.supv_pid = 4321;
  EXPECT_TRUE(owned.OwnsUnreapedSupervisorPid(4321));
  EXPECT_FALSE(owned.OwnsUnreapedSupervisorPid(9999));
  owned.MarkSupervisorReaped();
  EXPECT_FALSE(owned.OwnsUnreapedSupervisorPid(4321));

  StepInstance recovered(MakeStepSpec(8, crane::grpc::COMMON), 4321,
                         StepStatus::Running, nullptr);
  EXPECT_FALSE(recovered.OwnsUnreapedSupervisorPid(4321));
}

TEST(StepInstanceTest, TerminalOutcomePrecedenceAndSilentCleanup) {
  auto step = MakeStep(StepState::Running, false);
  EXPECT_FALSE(step->ResolveFinalTerminalStatus().has_value());
  EXPECT_TRUE(
      step->RecordTerminalStatus(MakeTerminal(StepStatus::Completed, 0, "ok")));
  EXPECT_FALSE(step->RecordTerminalStatus(
      MakeTerminal(StepStatus::Completed, 0, "duplicate ok")));
  EXPECT_TRUE(step->RecordTerminalStatus(
      MakeTerminal(StepStatus::Failed, 17, "first failure")));
  EXPECT_FALSE(step->RecordTerminalStatus(
      MakeTerminal(StepStatus::Failed, 42, "second failure")));
  EXPECT_FALSE(step->RecordTerminalStatus(
      MakeTerminal(StepStatus::Cancelled, 18, "late cancel")));
  step->RecordFallbackTerminalStatus(
      MakeTerminal(StepStatus::Failed, ExitCode::EC_RPC_ERR, "fallback"));
  ExpectResolved(*step, StepStatus::Failed, 17U, "first failure");

  step->MarkSilentCleanup();
  EXPECT_FALSE(step->ResolveFinalTerminalStatus().has_value());

  // BeginCleaning is ignored while Initializing and idempotent afterward.
  StepInstance init_step(MakeStepSpec(5, crane::grpc::COMMON));
  init_step.BeginCleaning();
  ExpectState(init_step, StepState::Initializing);
  init_step.CompleteInitialization();
  init_step.BeginCleaning();
  ExpectState(init_step, StepState::Cleaning);
  init_step.BeginCleaning();
  ExpectState(init_step, StepState::Cleaning);

  // Authoritative supervisor reports supersede synthetic timeout fallbacks.
  auto timeout_then_ok = MakeStep(StepState::Completing, false);
  timeout_then_ok->RecordFallbackTerminalStatus(MakeTerminal(
      StepStatus::Failed, ExitCode::EC_RPC_ERR, "timeout fallback"));
  EXPECT_FALSE(timeout_then_ok->HasAuthoritativeTerminal());
  ExpectResolved(*timeout_then_ok, StepStatus::Failed, ExitCode::EC_RPC_ERR);
  timeout_then_ok->RecordTerminalStatus(
      MakeTerminal(StepStatus::Completed, 0U, "authoritative ok"));
  EXPECT_TRUE(timeout_then_ok->HasAuthoritativeTerminal());
  ExpectResolved(*timeout_then_ok, StepStatus::Completed, 0U);

  auto timeout_then_fail = MakeStep(StepState::Completing, false);
  timeout_then_fail->RecordFallbackTerminalStatus(MakeTerminal(
      StepStatus::Failed, ExitCode::EC_RPC_ERR, "timeout fallback"));
  timeout_then_fail->RecordTerminalStatus(
      MakeTerminal(StepStatus::Cancelled, 137U, "real signal"));
  ExpectResolved(*timeout_then_fail, StepStatus::Cancelled, 137U,
                 "real signal");
}

}  // namespace
}  // namespace Craned
