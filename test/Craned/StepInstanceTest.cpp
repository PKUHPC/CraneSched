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

std::unique_ptr<StepInstance> MakeStepInPhase(StepInstance::Phase phase,
                                              bool is_daemon) {
  const auto spec =
      MakeStepSpec(is_daemon ? kDaemonStepId : 1,
                   is_daemon ? crane::grpc::DAEMON : crane::grpc::COMMON);
  switch (phase) {
  case StepInstance::Phase::Initializing:
    return std::make_unique<StepInstance>(spec);
  case StepInstance::Phase::Configuring:
    return std::make_unique<StepInstance>(spec, 1001, StepStatus::Configuring,
                                          nullptr);
  case StepInstance::Phase::Starting:
    return std::make_unique<StepInstance>(spec, 1001, StepStatus::Starting,
                                          nullptr);
  case StepInstance::Phase::Running:
    return std::make_unique<StepInstance>(spec, 1001, StepStatus::Running,
                                          nullptr);
  case StepInstance::Phase::Completing:
    return std::make_unique<StepInstance>(spec, 1001, StepStatus::Completing,
                                          nullptr);
  case StepInstance::Phase::Cleaning: {
    auto step = std::make_unique<StepInstance>(spec, 1001,
                                               StepStatus::Completing, nullptr);
    step->BeginCleaning();
    EXPECT_EQ(step->CurrentPhase(), StepInstance::Phase::Cleaning);
    return step;
  }
  }
  std::unreachable();
}

TEST(StepInstanceTest, DefaultAndRecoveredConstruction) {
  StepInstance fresh(MakeStepSpec(1, crane::grpc::COMMON));
  EXPECT_EQ(fresh.CurrentPhase(), StepInstance::Phase::Initializing);
  EXPECT_EQ(fresh.Status(), StepStatus::Configuring);
  EXPECT_TRUE(fresh.IsInitializing());
  EXPECT_FALSE(fresh.HasSupervisor());
  EXPECT_FALSE(fresh.CanExecute());

  // Recovered Configuring step has no worker and must land in Configuring,
  // not Initializing, so updates and cleanup cannot deadlock.
  StepInstance recovered_configuring(
      MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON), 199,
      StepStatus::Configuring, nullptr);
  EXPECT_EQ(recovered_configuring.CurrentPhase(),
            StepInstance::Phase::Configuring);
  EXPECT_EQ(recovered_configuring.Status(), StepStatus::Configuring);
  EXPECT_FALSE(recovered_configuring.IsInitializing());
  EXPECT_TRUE(recovered_configuring.IsConfiguring());
  EXPECT_TRUE(recovered_configuring.ApplyStatusUpdate(StepStatus::Running));
  EXPECT_EQ(recovered_configuring.CurrentPhase(), StepInstance::Phase::Running);
  recovered_configuring.BeginCleaning();
  EXPECT_EQ(recovered_configuring.CurrentPhase(),
            StepInstance::Phase::Cleaning);

  StepInstance recovered_starting(MakeStepSpec(1, crane::grpc::COMMON), 200,
                                  StepStatus::Starting, nullptr);
  EXPECT_EQ(recovered_starting.CurrentPhase(), StepInstance::Phase::Starting);
  EXPECT_EQ(recovered_starting.Status(), StepStatus::Starting);
  EXPECT_TRUE(recovered_starting.HasSupervisor());
  EXPECT_TRUE(recovered_starting.CanExecute());

  StepInstance recovered_daemon(
      MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON), 201,
      StepStatus::Starting, nullptr, true);
  EXPECT_EQ(recovered_daemon.CurrentPhase(), StepInstance::Phase::Running);
  EXPECT_EQ(recovered_daemon.Status(), StepStatus::Running);
  EXPECT_TRUE(recovered_daemon.IsTerminationStarted());

  // Recovered terminal status is held as a replaceable fallback:
  // PendingTerminal stays empty so status-wait grace ticks still give a live
  // supervisor time to report its real exit code, TerminalStatus exposes the
  // fallback for recovery sync, a real failure replaces the fallback, a bogus
  // Completed report promotes the recovered failure without downgrading it,
  // and a timeout fallback cannot overwrite a recovered status.
  StepInstance recovered_failed(
      MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON), 202, StepStatus::Failed,
      nullptr);
  EXPECT_EQ(recovered_failed.CurrentPhase(), StepInstance::Phase::Completing);
  EXPECT_EQ(recovered_failed.Status(), StepStatus::Completing);
  EXPECT_EQ(recovered_failed.SyncStatus(), StepStatus::Failed);
  EXPECT_FALSE(recovered_failed.PendingTerminal().has_value());
  EXPECT_TRUE(recovered_failed.HasTerminalStatus());
  ASSERT_TRUE(recovered_failed.TerminalStatus().has_value());
  EXPECT_EQ(recovered_failed.TerminalStatus()->final_status,
            StepStatus::Failed);
  EXPECT_EQ(recovered_failed.TerminalStatus()->exit_code, 1U);
  recovered_failed.RecordTerminalStatus(
      MakeTerminal(StepStatus::Failed, 137, "oom kill"));
  ASSERT_TRUE(recovered_failed.PendingTerminal().has_value());
  EXPECT_EQ(recovered_failed.ResolveFinalTerminalStatus()->exit_code, 137U);
  EXPECT_EQ(recovered_failed.ResolveFinalTerminalStatus()->reason, "oom kill");
  EXPECT_EQ(recovered_failed.SyncStatus(), StepStatus::Failed);

  StepInstance recovered_failed_downgrade(
      MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON), 203, StepStatus::Failed,
      nullptr);
  recovered_failed_downgrade.RecordTerminalStatus(
      MakeTerminal(StepStatus::Completed, 0, "shutdown"));
  ASSERT_TRUE(recovered_failed_downgrade.PendingTerminal().has_value());
  EXPECT_EQ(
      recovered_failed_downgrade.ResolveFinalTerminalStatus()->final_status,
      StepStatus::Failed);
  EXPECT_EQ(recovered_failed_downgrade.SyncStatus(), StepStatus::Failed);

  StepInstance recovered_completed(MakeStepSpec(2, crane::grpc::COMMON), 204,
                                   StepStatus::Completed, nullptr);
  EXPECT_EQ(recovered_completed.SyncStatus(), StepStatus::Completed);
  EXPECT_FALSE(recovered_completed.PendingTerminal().has_value());
  EXPECT_TRUE(recovered_completed.HasTerminalStatus());
  ASSERT_TRUE(recovered_completed.TerminalStatus().has_value());
  EXPECT_EQ(recovered_completed.TerminalStatus()->exit_code, 0U);
  recovered_completed.RecordFallbackTerminalStatus(
      MakeTerminal(StepStatus::Failed, ExitCode::EC_RPC_ERR, "timeout"));
  ASSERT_TRUE(recovered_completed.ResolveFinalTerminalStatus().has_value());
  EXPECT_EQ(recovered_completed.ResolveFinalTerminalStatus()->final_status,
            StepStatus::Completed);
  EXPECT_EQ(recovered_completed.ResolveFinalTerminalStatus()->exit_code, 0U);

  // Ordinary non-recovered Completing steps still sync as Completing so Ctld
  // drives the normal Completing -> FreeSteps -> terminal handshake.
  auto ordinary_completing =
      MakeStepInPhase(StepInstance::Phase::Completing, false);
  ordinary_completing->RecordTerminalStatus(
      MakeTerminal(StepStatus::Failed, 7, "ordinary failure"));
  EXPECT_EQ(ordinary_completing->Status(), StepStatus::Completing);
  EXPECT_EQ(ordinary_completing->SyncStatus(), StepStatus::Completing);
}

TEST(StepInstanceTest, StatusTransitionMatrixRejectsBackwardAndInvalidUpdates) {
  struct Case {
    const char* name;
    bool is_daemon;
    StepInstance::Phase initial;
    StepStatus incoming;
    bool expected_accepted;
    StepInstance::Phase expected_phase;
  };

  const Case cases[] = {
      {"invalid_in_init", false, StepInstance::Phase::Initializing,
       StepStatus::Pending, false, StepInstance::Phase::Initializing},
      {"configuring_in_running", false, StepInstance::Phase::Running,
       StepStatus::Configuring, false, StepInstance::Phase::Running},
      {"suspended_in_running", false, StepInstance::Phase::Running,
       StepStatus::Suspended, false, StepInstance::Phase::Running},
      {"invalid_in_cleaning", false, StepInstance::Phase::Cleaning,
       StepStatus::Invalid, false, StepInstance::Phase::Cleaning},
      {"unknown_wire_enum_rejected", false, StepInstance::Phase::Running,
       static_cast<StepStatus>(999), false, StepInstance::Phase::Running},

      {"common_starting_in_init", false, StepInstance::Phase::Initializing,
       StepStatus::Starting, true, StepInstance::Phase::Initializing},
      {"common_running_in_init_rejected", false,
       StepInstance::Phase::Initializing, StepStatus::Running, false,
       StepInstance::Phase::Initializing},
      {"daemon_starting_in_init_rejected", true,
       StepInstance::Phase::Initializing, StepStatus::Starting, false,
       StepInstance::Phase::Initializing},
      {"daemon_running_in_init", true, StepInstance::Phase::Initializing,
       StepStatus::Running, true, StepInstance::Phase::Initializing},
      {"completing_in_init_waits_for_join", false,
       StepInstance::Phase::Initializing, StepStatus::Completing, true,
       StepInstance::Phase::Initializing},

      {"common_configuring_to_starting", false,
       StepInstance::Phase::Configuring, StepStatus::Starting, true,
       StepInstance::Phase::Starting},
      {"common_configuring_rejects_running", false,
       StepInstance::Phase::Configuring, StepStatus::Running, false,
       StepInstance::Phase::Configuring},
      {"daemon_configuring_to_running", true, StepInstance::Phase::Configuring,
       StepStatus::Running, true, StepInstance::Phase::Running},
      {"daemon_configuring_rejects_starting", true,
       StepInstance::Phase::Configuring, StepStatus::Starting, false,
       StepInstance::Phase::Configuring},
      {"configuring_to_completing", false, StepInstance::Phase::Configuring,
       StepStatus::Completing, true, StepInstance::Phase::Completing},

      {"starting_to_running", false, StepInstance::Phase::Starting,
       StepStatus::Running, true, StepInstance::Phase::Running},
      {"starting_to_completing", false, StepInstance::Phase::Starting,
       StepStatus::Completing, true, StepInstance::Phase::Completing},
      {"running_to_completing", false, StepInstance::Phase::Running,
       StepStatus::Completing, true, StepInstance::Phase::Completing},
      {"running_to_failed_enters_completing", false,
       StepInstance::Phase::Running, StepStatus::Failed, true,
       StepInstance::Phase::Completing},

      {"running_rejects_starting", false, StepInstance::Phase::Running,
       StepStatus::Starting, false, StepInstance::Phase::Running},
      {"completing_rejects_starting", false, StepInstance::Phase::Completing,
       StepStatus::Starting, false, StepInstance::Phase::Completing},
      {"completing_rejects_running", false, StepInstance::Phase::Completing,
       StepStatus::Running, false, StepInstance::Phase::Completing},
      {"cleaning_rejects_running", false, StepInstance::Phase::Cleaning,
       StepStatus::Running, false, StepInstance::Phase::Cleaning},
      {"cleaning_keeps_cleaning_on_terminal", false,
       StepInstance::Phase::Cleaning, StepStatus::Completed, true,
       StepInstance::Phase::Cleaning},
  };

  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    auto step = MakeStepInPhase(c.initial, c.is_daemon);
    EXPECT_EQ(step->ApplyStatusUpdate(c.incoming), c.expected_accepted);
    EXPECT_EQ(step->CurrentPhase(), c.expected_phase);
  }
}

TEST(StepInstanceTest, InitializingRejectsLateReadyStatusAfterCompleting) {
  StepInstance common(MakeStepSpec(1, crane::grpc::COMMON));
  EXPECT_TRUE(common.ApplyStatusUpdate(StepStatus::Completing));
  EXPECT_FALSE(common.ApplyStatusUpdate(StepStatus::Starting));
  common.CompleteInitialization();
  EXPECT_EQ(common.CurrentPhase(), StepInstance::Phase::Completing);

  StepInstance daemon(MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON));
  EXPECT_TRUE(daemon.ApplyStatusUpdate(StepStatus::Completing));
  EXPECT_FALSE(daemon.ApplyStatusUpdate(StepStatus::Running));
  daemon.CompleteInitialization();
  EXPECT_EQ(daemon.CurrentPhase(), StepInstance::Phase::Completing);
}

TEST(StepInstanceTest, CompleteInitializationAdvancesAccordingToSpawnOutcome) {
  // Spawned supervisors without a readiness report land in Configuring, not
  // Starting/Running, until SupervisorFinishInit reports readiness.
  StepInstance common_configuring(MakeStepSpec(1, crane::grpc::COMMON));
  common_configuring.supv_pid = 300;
  common_configuring.CompleteInitialization();
  EXPECT_EQ(common_configuring.CurrentPhase(),
            StepInstance::Phase::Configuring);
  EXPECT_EQ(common_configuring.Status(), StepStatus::Configuring);
  EXPECT_FALSE(common_configuring.CanExecute());
  EXPECT_TRUE(common_configuring.ApplyStatusUpdate(StepStatus::Starting));
  EXPECT_EQ(common_configuring.CurrentPhase(), StepInstance::Phase::Starting);
  EXPECT_TRUE(common_configuring.CanExecute());

  StepInstance daemon_configuring(
      MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON));
  daemon_configuring.supv_pid = 301;
  daemon_configuring.CompleteInitialization();
  EXPECT_EQ(daemon_configuring.CurrentPhase(),
            StepInstance::Phase::Configuring);
  EXPECT_EQ(daemon_configuring.Status(), StepStatus::Configuring);
  EXPECT_TRUE(daemon_configuring.ApplyStatusUpdate(StepStatus::Running));
  EXPECT_EQ(daemon_configuring.CurrentPhase(), StepInstance::Phase::Running);

  // Readiness reported during Initializing is reflected by Status() for
  // reconnect sync and applied to Phase on join.
  StepInstance common_ready(MakeStepSpec(2, crane::grpc::COMMON));
  common_ready.supv_pid = 302;
  EXPECT_TRUE(common_ready.ApplyStatusUpdate(StepStatus::Starting));
  EXPECT_TRUE(common_ready.IsInitializing());
  EXPECT_EQ(common_ready.Status(), StepStatus::Starting);
  common_ready.CompleteInitialization();
  EXPECT_EQ(common_ready.CurrentPhase(), StepInstance::Phase::Starting);

  StepInstance daemon_ready(MakeStepSpec(kDaemonStepId, crane::grpc::DAEMON));
  daemon_ready.supv_pid = 303;
  EXPECT_TRUE(daemon_ready.ApplyStatusUpdate(StepStatus::Running));
  EXPECT_TRUE(daemon_ready.IsInitializing());
  EXPECT_EQ(daemon_ready.Status(), StepStatus::Running);
  daemon_ready.CompleteInitialization();
  EXPECT_EQ(daemon_ready.CurrentPhase(), StepInstance::Phase::Running);

  // Step without supervisor (e.g. skipped due to Free/Cancel) enters
  // Completing even if a Starting/Running status arrived during Initializing.
  StepInstance no_supv(MakeStepSpec(3, crane::grpc::COMMON));
  EXPECT_TRUE(no_supv.ApplyStatusUpdate(StepStatus::Starting));
  no_supv.CompleteInitialization();
  EXPECT_EQ(no_supv.CurrentPhase(), StepInstance::Phase::Completing);
  EXPECT_FALSE(no_supv.HasSupervisor());

  // Step that failed during initialization enters Completing even if pid > 0.
  StepInstance init_failed(MakeStepSpec(4, crane::grpc::COMMON));
  init_failed.supv_pid = 304;
  EXPECT_TRUE(init_failed.ApplyStatusUpdate(StepStatus::Completing));
  init_failed.RecordTerminalStatus(
      MakeTerminal(StepStatus::Failed, ExitCode::EC_PROLOG_ERR, "prolog"));
  init_failed.CompleteInitialization();
  EXPECT_EQ(init_failed.CurrentPhase(), StepInstance::Phase::Completing);
}

TEST(StepInstanceTest, ExecuteIsSingleShotAndBlockedByStopIntent) {
  auto step = MakeStepInPhase(StepInstance::Phase::Starting, false);
  EXPECT_TRUE(step->TryBeginExecute());
  EXPECT_EQ(step->CurrentPhase(), StepInstance::Phase::Running);
  EXPECT_FALSE(step->TryBeginExecute());

  auto freed = MakeStepInPhase(StepInstance::Phase::Starting, false);
  freed->RequestFree();
  EXPECT_FALSE(freed->CanExecute());
  EXPECT_FALSE(freed->TryBeginExecute());
  EXPECT_EQ(freed->CurrentPhase(), StepInstance::Phase::Starting);

  // Normal completion can be upgraded by a real cancel; first real cancel wins.
  auto cancelled = MakeStepInPhase(StepInstance::Phase::Starting, false);
  cancelled->RequestCancel(crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  EXPECT_FALSE(cancelled->HasNonNormalCancel());
  cancelled->RequestCancel(crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  cancelled->RequestCancel(crane::grpc::TERMINATE_SOURCE_PREEMPT);
  EXPECT_EQ(cancelled->CancelSource(),
            crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_TRUE(cancelled->HasNonNormalCancel());
  EXPECT_TRUE(cancelled->IsTerminationStarted());
  EXPECT_FALSE(cancelled->TryBeginExecute());

  auto daemon = MakeStepInPhase(StepInstance::Phase::Running, true);
  daemon->RequestCancel(crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_FALSE(daemon->IsTerminationStarted());
}

TEST(StepInstanceTest, TerminalOutcomeAndDaemonFailurePrecedence) {
  auto step = MakeStepInPhase(StepInstance::Phase::Running, false);
  EXPECT_FALSE(step->ResolveFinalTerminalStatus().has_value());

  step->RecordTerminalStatus(MakeTerminal(StepStatus::Completed, 0, "ok"));
  step->RecordTerminalStatus(
      MakeTerminal(StepStatus::Failed, 17, "first failure"));
  step->RecordTerminalStatus(
      MakeTerminal(StepStatus::Cancelled, 18, "late cancel"));
  step->RecordFallbackTerminalStatus(
      MakeTerminal(StepStatus::Failed, ExitCode::EC_RPC_ERR, "fallback"));

  const auto resolved = step->ResolveFinalTerminalStatus();
  ASSERT_TRUE(resolved.has_value());
  EXPECT_EQ(resolved->final_status, StepStatus::Failed);
  EXPECT_EQ(resolved->exit_code, 17U);

  // RecordDaemonFailure ignores Completed, accepts first non-success, and
  // ignores subsequent daemon failures.
  auto child_ok = MakeStepInPhase(StepInstance::Phase::Starting, false);
  child_ok->RecordDaemonFailure(MakeTerminal(StepStatus::Completed, 0, "ok"));
  child_ok->RecordDaemonFailure(MakeTerminal(StepStatus::Failed, 42, "daemon"));
  child_ok->RecordDaemonFailure(
      MakeTerminal(StepStatus::Cancelled, 99, "second"));
  child_ok->RecordTerminalStatus(MakeTerminal(StepStatus::Completed, 0, ""));
  const auto cascaded = child_ok->ResolveFinalTerminalStatus();
  ASSERT_TRUE(cascaded.has_value());
  EXPECT_EQ(cascaded->final_status, StepStatus::Failed);
  EXPECT_EQ(cascaded->exit_code, 42U);

  // RecordDaemonFailure must not overwrite a step that already recorded
  // Completed or was recovered in Completed.
  auto already_done = MakeStepInPhase(StepInstance::Phase::Running, false);
  already_done->RecordTerminalStatus(
      MakeTerminal(StepStatus::Completed, 0, "done"));
  already_done->RecordDaemonFailure(
      MakeTerminal(StepStatus::Failed, 42, "late daemon"));
  ASSERT_TRUE(already_done->ResolveFinalTerminalStatus().has_value());
  EXPECT_EQ(already_done->ResolveFinalTerminalStatus()->final_status,
            StepStatus::Completed);

  StepInstance recovered_done_child(MakeStepSpec(6, crane::grpc::COMMON), 204,
                                    StepStatus::Completed, nullptr);
  recovered_done_child.RecordDaemonFailure(
      MakeTerminal(StepStatus::Failed, 42, "late daemon"));
  ASSERT_TRUE(recovered_done_child.ResolveFinalTerminalStatus().has_value());
  EXPECT_EQ(recovered_done_child.ResolveFinalTerminalStatus()->final_status,
            StepStatus::Completed);
  EXPECT_EQ(recovered_done_child.ResolveFinalTerminalStatus()->exit_code, 0U);

  child_ok->MarkSilentCleanup();
  EXPECT_FALSE(child_ok->ResolveFinalTerminalStatus().has_value());

  StepInstance init_step(MakeStepSpec(5, crane::grpc::COMMON));
  init_step.BeginCleaning();
  EXPECT_EQ(init_step.CurrentPhase(), StepInstance::Phase::Initializing);
  init_step.CompleteInitialization();
  init_step.BeginCleaning();
  EXPECT_EQ(init_step.CurrentPhase(), StepInstance::Phase::Cleaning);
  init_step.BeginCleaning();
  EXPECT_EQ(init_step.CurrentPhase(), StepInstance::Phase::Cleaning);

  // SetDaemonJobCleanup / TakeDaemonJobCleanup are set-once and move-once.
  auto daemon = MakeStepInPhase(StepInstance::Phase::Completing, true);
  EXPECT_FALSE(daemon->HasDaemonJobCleanup());
  daemon->SetDaemonJobCleanup(
      StepInstance::DaemonJobCleanupCtx{.epilog_env = {{"FIRST", "1"}}});
  EXPECT_TRUE(daemon->HasDaemonJobCleanup());
  daemon->SetDaemonJobCleanup(
      StepInstance::DaemonJobCleanupCtx{.epilog_env = {{"SECOND", "2"}}});
  auto taken = daemon->TakeDaemonJobCleanup();
  ASSERT_TRUE(taken.has_value());
  EXPECT_EQ(taken->epilog_env.at("FIRST"), "1");
  EXPECT_FALSE(daemon->HasDaemonJobCleanup());
  EXPECT_FALSE(daemon->TakeDaemonJobCleanup().has_value());

  // Authoritative supervisor reports must supersede synthetic timeout/pre-start
  // fallback statuses, both for Completed/0 and for authoritative failures.
  auto timeout_then_ok =
      MakeStepInPhase(StepInstance::Phase::Completing, false);
  timeout_then_ok->RecordFallbackTerminalStatus(MakeTerminal(
      StepStatus::Failed, ExitCode::EC_RPC_ERR, "timeout fallback"));
  EXPECT_FALSE(timeout_then_ok->PendingTerminal().has_value());
  ASSERT_TRUE(timeout_then_ok->HasTerminalStatus());
  EXPECT_EQ(timeout_then_ok->TerminalStatus()->final_status,
            StepStatus::Failed);
  timeout_then_ok->RecordTerminalStatus(
      MakeTerminal(StepStatus::Completed, 0U, "authoritative ok"));
  ASSERT_TRUE(timeout_then_ok->PendingTerminal().has_value());
  EXPECT_EQ(timeout_then_ok->ResolveFinalTerminalStatus()->final_status,
            StepStatus::Completed);
  EXPECT_EQ(timeout_then_ok->ResolveFinalTerminalStatus()->exit_code, 0U);

  auto timeout_then_fail =
      MakeStepInPhase(StepInstance::Phase::Completing, false);
  timeout_then_fail->RecordFallbackTerminalStatus(MakeTerminal(
      StepStatus::Failed, ExitCode::EC_RPC_ERR, "timeout fallback"));
  timeout_then_fail->RecordTerminalStatus(
      MakeTerminal(StepStatus::Cancelled, 137U, "real signal"));
  const auto real_fail = timeout_then_fail->ResolveFinalTerminalStatus();
  ASSERT_TRUE(real_fail.has_value());
  EXPECT_EQ(real_fail->final_status, StepStatus::Cancelled);
  EXPECT_EQ(real_fail->exit_code, 137U);
  EXPECT_EQ(real_fail->reason, "real signal");

  // RequestCancel upgrades NORMAL_COMPLETION -> FRONTEND_DISCONNECT ->
  // USER_CANCEL/PREEMPT, and never downgrades.
  auto interactive = MakeStepInPhase(StepInstance::Phase::Running, false);
  interactive->RequestCancel(crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  EXPECT_EQ(interactive->CancelSource(),
            crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  interactive->RequestCancel(crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
  EXPECT_EQ(interactive->CancelSource(),
            crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
  interactive->RequestCancel(crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  EXPECT_EQ(interactive->CancelSource(),
            crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
  interactive->RequestCancel(crane::grpc::TERMINATE_SOURCE_PREEMPT);
  EXPECT_EQ(interactive->CancelSource(), crane::grpc::TERMINATE_SOURCE_PREEMPT);
  interactive->RequestCancel(crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
  EXPECT_EQ(interactive->CancelSource(), crane::grpc::TERMINATE_SOURCE_PREEMPT);
}

}  // namespace
}  // namespace Craned
