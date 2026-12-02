/**
 * Copyright (c) 2024 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 */

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "Database/EmbeddedDbClient.h"
#include "crane/Logger.h"

namespace fs = std::filesystem;

namespace {

class TestStepInCtld final : public Ctld::StepInCtld {
 public:
  [[nodiscard]] crane::grpc::StepToD GetStepToD(
      const CranedId& /*craned_id*/) const override {
    return {};
  }
};

std::string DbBasePath(std::string_view backend) {
  return fmt::format("{}/embedded_db_client_test_{}_{}", CRANE_BUILD_DIRECTORY,
                     backend, ::getpid());
}

void CleanupDbPath(const std::string& db_path) {
  fs::remove_all(db_path);
  fs::remove_all(db_path + ".rocksdb");
  fs::remove(db_path + "var");
  fs::remove(db_path + "fix");
  fs::remove(db_path + "resv");
  fs::remove(db_path + "step_var");
  fs::remove(db_path + "step_fix");
}

std::unique_ptr<Ctld::JobInCtld> MakeJob(const std::string& name,
                                         crane::grpc::JobStatus status) {
  auto job = std::make_unique<Ctld::JobInCtld>();
  job->MutableJobToCtld()->set_name(name);
  job->MutableJobToCtld()->set_type(crane::grpc::Batch);
  job->SetUsername("crane-test");
  job->SetStatus(status);
  return job;
}

std::unique_ptr<TestStepInCtld> MakeStep(Ctld::JobInCtld* job,
                                         const std::string& name) {
  auto step = std::make_unique<TestStepInCtld>();
  step->job = job;
  step->job_id = job->JobId();
  step->type = crane::grpc::Batch;
  step->SetStepType(crane::grpc::COMMON);
  step->MutableStepToCtld()->set_job_id(job->JobId());
  step->MutableStepToCtld()->set_type(crane::grpc::Batch);
  step->MutableStepToCtld()->set_name(name);
  step->SetStatus(crane::grpc::Pending);
  return step;
}

void RunEmbeddedDbSmoke(const std::string& backend) {
  g_config.CraneEmbeddedDbBackend = backend;
  g_config.RocksDb.SyncWrites = true;

  const std::string db_path = DbBasePath(backend);
  CleanupDbPath(db_path);

  auto client = Ctld::MakeEmbeddedDbClient();
  ASSERT_NE(client, nullptr);
  ASSERT_TRUE(client->Init(db_path));

  auto pending = MakeJob("pending-job", crane::grpc::Pending);
  auto running = MakeJob("running-job", crane::grpc::Running);

  std::vector<Ctld::JobInCtld*> jobs{pending.get(), running.get()};
  ASSERT_TRUE(client->AppendJobsToPendingAndAdvanceJobIds(jobs));
  EXPECT_EQ(pending->JobId(), 1);
  EXPECT_EQ(pending->JobDbId(), 1);
  EXPECT_EQ(running->JobId(), 2);
  EXPECT_EQ(running->JobDbId(), 2);

  crane::grpc::JobInEmbeddedDb job_in_db;
  ASSERT_TRUE(client->FetchJobDataInDb(0, pending->JobDbId(), &job_in_db));
  EXPECT_EQ(job_in_db.job_to_ctld().name(), "pending-job");
  EXPECT_EQ(job_in_db.runtime_attr().job_id(), pending->JobId());
  EXPECT_EQ(job_in_db.runtime_attr().job_db_id(), pending->JobDbId());
  EXPECT_EQ(job_in_db.runtime_attr().status(), crane::grpc::Pending);

  pending->SetStatus(crane::grpc::Completed);
  Ctld::txn_id_t txn_id = 0;
  ASSERT_TRUE(client->BeginVariableDbTransaction(&txn_id));
  ASSERT_TRUE(client->UpdateRuntimeAttrOfJob(txn_id, pending->JobDbId(),
                                             pending->RuntimeAttr()));
  ASSERT_TRUE(client->CommitVariableDbTransaction(txn_id));
  job_in_db.Clear();
  ASSERT_TRUE(client->FetchJobDataInDb(0, pending->JobDbId(), &job_in_db));
  EXPECT_EQ(job_in_db.runtime_attr().status(), crane::grpc::Completed);

  auto step = MakeStep(running.get(), "running-step");
  std::vector<Ctld::StepInCtld*> steps{step.get()};
  ASSERT_TRUE(client->AppendSteps(steps));
  EXPECT_EQ(step->StepId(), 0);
  EXPECT_EQ(step->StepDbId(), 1);

  crane::grpc::StepInEmbeddedDb step_in_db;
  ASSERT_TRUE(client->FetchStepDataInDb(0, step->StepDbId(), &step_in_db));
  EXPECT_EQ(step_in_db.step_to_ctld().job_id(), running->JobId());
  EXPECT_EQ(step_in_db.step_to_ctld().name(), "running-step");
  EXPECT_EQ(step_in_db.runtime_attr().step_id(), step->StepId());
  EXPECT_EQ(step_in_db.runtime_attr().step_db_id(), step->StepDbId());

  ASSERT_TRUE(client->PurgeEndedJobs({{pending->JobId(), pending->JobDbId()}}));
  job_in_db.Clear();
  EXPECT_FALSE(client->FetchJobDataInDb(0, pending->JobDbId(), &job_in_db));

  client.reset();

  auto recovered_client = Ctld::MakeEmbeddedDbClient();
  ASSERT_NE(recovered_client, nullptr);
  ASSERT_TRUE(recovered_client->Init(db_path));

  Ctld::EmbeddedDbClient::DbSnapshot snapshot;
  ASSERT_TRUE(recovered_client->RetrieveLastSnapshot(&snapshot));
  EXPECT_TRUE(snapshot.pending_queue.empty());
  EXPECT_TRUE(snapshot.final_queue.empty());
  ASSERT_EQ(snapshot.running_queue.size(), 1);
  ASSERT_TRUE(snapshot.running_queue.contains(running->JobDbId()));
  EXPECT_EQ(snapshot.running_queue.at(running->JobDbId()).job_to_ctld().name(),
            "running-job");

  Ctld::EmbeddedDbClient::StepDbSnapshot step_snapshot;
  ASSERT_TRUE(recovered_client->RetrieveStepInfo(&step_snapshot));
  ASSERT_TRUE(step_snapshot.steps.contains(running->JobId()));
  ASSERT_EQ(step_snapshot.steps.at(running->JobId()).size(), 1);
  EXPECT_EQ(step_snapshot.steps.at(running->JobId())[0].step_to_ctld().name(),
            "running-step");

  auto recovered_step = MakeStep(running.get(), "recovered-running-step");
  ASSERT_TRUE(recovered_client->AppendSteps({recovered_step.get()}));
  EXPECT_EQ(recovered_step->StepId(), 1);
  EXPECT_EQ(recovered_step->StepDbId(), 2);

  ASSERT_TRUE(recovered_client->PurgeEndedSteps(
      {step->StepDbId(), recovered_step->StepDbId()}));
  step_in_db.Clear();
  EXPECT_FALSE(
      recovered_client->FetchStepDataInDb(0, step->StepDbId(), &step_in_db));

  recovered_client.reset();
  CleanupDbPath(db_path);
}

}  // namespace

TEST(EmbeddedDbClientTest, RocksDbStepCountersArePerJob) {
  g_config.CraneEmbeddedDbBackend = "RocksDB";

  const std::string db_path = DbBasePath("RocksDbStepCounters");
  CleanupDbPath(db_path);

  auto client = Ctld::MakeEmbeddedDbClient();
  ASSERT_NE(client, nullptr);
  ASSERT_TRUE(client->Init(db_path));

  auto purged_job = MakeJob("purged-job", crane::grpc::Running);
  auto reset_job = MakeJob("reset-job", crane::grpc::Running);
  ASSERT_TRUE(client->AppendJobsToPendingAndAdvanceJobIds(
      {purged_job.get(), reset_job.get()}));

  auto purged_job_step = MakeStep(purged_job.get(), "purged-job-step");
  auto reset_job_step = MakeStep(reset_job.get(), "reset-job-step");
  ASSERT_TRUE(
      client->AppendSteps({purged_job_step.get(), reset_job_step.get()}));
  EXPECT_EQ(purged_job_step->StepId(), 0);
  EXPECT_EQ(reset_job_step->StepId(), 0);
  EXPECT_EQ(purged_job_step->StepDbId(), 1);
  EXPECT_EQ(reset_job_step->StepDbId(), 2);

  ASSERT_TRUE(
      client->PurgeEndedJobs({{purged_job->JobId(), purged_job->JobDbId()}}));
  ASSERT_TRUE(client->ResetJobStepIdCounter(reset_job->JobId()));

  auto purged_job_step_after_purge =
      MakeStep(purged_job.get(), "purged-job-step-after-purge");
  auto reset_job_step_after_reset =
      MakeStep(reset_job.get(), "reset-job-step-after-reset");
  ASSERT_TRUE(client->AppendSteps(
      {purged_job_step_after_purge.get(), reset_job_step_after_reset.get()}));
  EXPECT_EQ(purged_job_step_after_purge->StepId(), 0);
  EXPECT_EQ(reset_job_step_after_reset->StepId(), 0);
  EXPECT_EQ(purged_job_step_after_purge->StepDbId(), 3);
  EXPECT_EQ(reset_job_step_after_reset->StepDbId(), 4);

  client.reset();

  client = Ctld::MakeEmbeddedDbClient();
  ASSERT_NE(client, nullptr);
  ASSERT_TRUE(client->Init(db_path));

  auto purged_job_step_after_restart =
      MakeStep(purged_job.get(), "purged-job-step-after-restart");
  auto reset_job_step_after_restart =
      MakeStep(reset_job.get(), "reset-job-step-after-restart");
  ASSERT_TRUE(client->AppendSteps({purged_job_step_after_restart.get(),
                                   reset_job_step_after_restart.get()}));
  EXPECT_EQ(purged_job_step_after_restart->StepId(), 1);
  EXPECT_EQ(reset_job_step_after_restart->StepId(), 1);
  EXPECT_EQ(purged_job_step_after_restart->StepDbId(), 5);
  EXPECT_EQ(reset_job_step_after_restart->StepDbId(), 6);

  client.reset();
  CleanupDbPath(db_path);
}

TEST(EmbeddedDbClientTest, RejectsLegacyStoreWithoutCreatingRocksDB) {
  const auto path = DbBasePath("legacy-only");
  CleanupDbPath(path);
  std::ofstream(path + "var") << "legacy";
  auto client = Ctld::MakeEmbeddedDbClient();
  EXPECT_FALSE(client->Init(path));
  EXPECT_FALSE(fs::exists(path + ".rocksdb"));
  EXPECT_EQ(fs::file_size(path + "var"), 6U);
  CleanupDbPath(path);
}

TEST(EmbeddedDbClientTest, ReplaysTerminalStepsAfterFailedJobCheckpoint) {
  using namespace crane::grpc;
  const auto path = DbBasePath("RocksDB-terminal-recovery");
  CleanupDbPath(path);
  const auto open_db = [&] {
    auto db = Ctld::MakeEmbeddedDbClient();
    EXPECT_TRUE(db->Init(path));
    return db;
  };
  auto db = open_db();
  auto job = MakeJob("batch", Running);
  job->SetFieldsByJobToCtld(job->JobToCtld());
  job->SetCranedIds({"n1"});
  job->SetPrimaryStepStatus(Invalid);
  job->SetEndTimeByUnixSecond(1000);
  ASSERT_TRUE(db->AppendJobsToPendingAndAdvanceJobIds({job.get()}));
  auto daemon = MakeStep(job.get(), "daemon");
  daemon->SetStepType(DAEMON);
  daemon->SetStatus(Completing);
  auto primary = MakeStep(job.get(), "batch");
  primary->SetStepType(PRIMARY);
  primary->SetStatus(Failed);
  primary->SetExitCode(7);
  primary->SetEndTime(absl::FromUnixSeconds(100));
  auto common = MakeStep(job.get(), "worker");
  common->SetStatus(Failed);
  common->SetExitCode(3);
  ASSERT_TRUE(db->AppendSteps({daemon.get(), primary.get(), common.get()}));

  // The step transaction is durable, but the corresponding job checkpoint
  // cannot be committed with an expired transaction handle.
  Ctld::txn_id_t expired;
  ASSERT_TRUE(db->BeginVariableDbTransaction(&expired));
  ASSERT_TRUE(db->CommitVariableDbTransaction(expired));
  job->SetPrimaryStepStatus(Failed);
  job->SetPrimaryStepExitCode(7);
  ASSERT_FALSE(
      db->UpdateRuntimeAttrOfJob(expired, job->JobDbId(), job->RuntimeAttr()));
  db.reset();
  db = open_db();
  const auto restart = [&](Ctld::JobInCtld& recovered) {
    JobInEmbeddedDb saved;
    ASSERT_TRUE(db->FetchJobDataInDb(0, job->JobDbId(), &saved));
    recovered.SetFieldsByJobToCtld(saved.job_to_ctld());
    recovered.SetFieldsByRuntimeAttrOfJob(saved.runtime_attr());
    Ctld::EmbeddedDbClient::StepDbSnapshot steps;
    ASSERT_TRUE(db->RetrieveStepInfo(&steps));
    if (recovered.RecoverTerminalStepOutcomes(steps.steps.at(job->JobId())))
      ASSERT_TRUE(db->UpdateRuntimeAttrOfJob(0, recovered.JobDbId(),
                                             recovered.RuntimeAttr()));
  };
  Ctld::JobInCtld cleaning;
  restart(cleaning);
  EXPECT_EQ(cleaning.Status(), Running);
  EXPECT_EQ(cleaning.PrimaryStepStatus(), Failed);
  EXPECT_EQ(cleaning.PrimaryStepExitCode(), 7U);
  EXPECT_EQ(cleaning.RuntimeAttr().max_step_wait_status(), 3U << 8);
  ASSERT_TRUE(db->PurgeEndedSteps({primary->StepDbId(), common->StepDbId()}));

  auto peer = MakeStep(job.get(), "worker");
  peer->SetStatus(Running);
  ASSERT_TRUE(db->AppendSteps({peer.get()}));
  daemon->SetStatus(Completed);
  daemon->SetEndTime(absl::FromUnixSeconds(109));
  ASSERT_TRUE(db->UpdateRuntimeAttrOfStep(0, daemon->StepDbId(),
                                          daemon->RuntimeAttr()));
  db.reset();
  db = open_db();
  Ctld::JobInCtld still_running;
  restart(still_running);
  EXPECT_EQ(still_running.Status(), Running);
  EXPECT_EQ(still_running.PrimaryStepExitCode(), 7U);

  // Compare otherwise identical snapshots: only a recoverable peer can
  // keep the allocation live after the daemon has confirmed cleanup.
  peer->SetStatus(Pending);
  ASSERT_TRUE(
      db->UpdateRuntimeAttrOfStep(0, peer->StepDbId(), peer->RuntimeAttr()));
  db.reset();
  db = open_db();
  Ctld::JobInCtld finished;
  restart(finished);
  EXPECT_EQ(finished.Status(), Failed);
  EXPECT_EQ(finished.ExitCode(), 7U);
  EXPECT_EQ(finished.EndTimeInUnixSecond(), 109);
  Ctld::EmbeddedDbClient::DbSnapshot snapshot;
  ASSERT_TRUE(db->RetrieveLastSnapshot(&snapshot));
  EXPECT_TRUE(snapshot.running_queue.empty());
  ASSERT_TRUE(snapshot.final_queue.contains(job->JobDbId()));
  EXPECT_EQ(snapshot.final_queue.at(job->JobDbId()).runtime_attr().exit_code(),
            7U);
  db.reset();
  CleanupDbPath(path);
}

TEST(EmbeddedDbClientTest, RocksDbCurrentApiSmoke) {
  RunEmbeddedDbSmoke("RocksDB");
}

TEST(EmbeddedDbClientTest, RequeueAndArchiveSurviveRestart) {
  using namespace crane::grpc;
  const auto path = DbBasePath("outbox-restart");
  CleanupDbPath(path);
  auto db = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(db->Init(path));
  auto job = MakeJob("retry", Running);
  ASSERT_TRUE(db->AppendJobsToPendingAndAdvanceJobIds({job.get()}));
  auto step = MakeStep(job.get(), "attempt-zero");
  step->SetJobDbId(job->JobDbId());
  ASSERT_TRUE(db->AppendSteps({step.get()}));
  job->SetStatus(Failed);
  job->SetExitCode(17);
  step->SetStatus(Failed);
  step->SetExitCode(17);
  Ctld::EmbeddedDbClient::TerminalBatch batch;
  auto& prev = batch.jobs.emplace_back();
  *prev.mutable_job_to_ctld() = job->JobToCtld();
  *prev.mutable_runtime_attr() = job->RuntimeAttr();
  auto& prev_step = batch.steps.emplace_back();
  *prev_step.mutable_step_to_ctld() = step->StepToCtld();
  *prev_step.mutable_runtime_attr() = step->RuntimeAttr();
  job->ResetForRequeue();
  batch.successors.emplace(job->JobDbId(), job->RuntimeAttr());
  ASSERT_TRUE(db->CommitTerminal(batch));
  db.reset();
  db = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(db->Init(path));
  std::vector<Ctld::EmbeddedDbClient::OutboxEntry> entries;
  ASSERT_TRUE(db->ReadOutbox("", 1, &entries));
  ASSERT_EQ(entries.size(), 1U);
  JobInEmbeddedDb archived;
  ASSERT_TRUE(archived.ParseFromString(entries[0].value));
  EXPECT_EQ(archived.runtime_attr().exit_code(), 17U);
  EXPECT_EQ(archived.runtime_attr().requeue_count(), 0);
  const auto job_key = entries[0].key;
  ASSERT_TRUE(db->ReadOutbox(job_key, 10, &entries));
  ASSERT_EQ(entries.size(), 1U);
  StepInEmbeddedDb archived_step;
  ASSERT_TRUE(archived_step.ParseFromString(entries[0].value));
  EXPECT_EQ(archived_step.runtime_attr().job_db_id(), job->JobDbId());
  EXPECT_EQ(archived_step.runtime_attr().step_id(), 0U);
  ASSERT_TRUE(db->ConfirmOutbox({job_key, entries[0].key}));
  ASSERT_TRUE(db->ReadOutbox("", 10, &entries));
  EXPECT_TRUE(entries.empty());
  JobInEmbeddedDb active;
  ASSERT_TRUE(db->FetchJobDataInDb(0, job->JobDbId(), &active));
  EXPECT_EQ(active.runtime_attr().status(), Pending);
  EXPECT_EQ(active.runtime_attr().requeue_count(), 1);
  auto next = MakeStep(job.get(), "attempt-one");
  ASSERT_TRUE(db->AppendSteps({next.get()}));
  EXPECT_EQ(next->StepId(), 0);
  db.reset();
  CleanupDbPath(path);
}
