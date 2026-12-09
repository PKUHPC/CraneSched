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
#include <memory>
#include <string>
#include <vector>

#include "Database/EmbeddedDbClient.h"
#include "Database/RocksDbEmbeddedStore.h"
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

class EmbeddedDbClientTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char dir[] = "/tmp/crane-embedded-db-XXXXXX";
    ASSERT_NE(::mkdtemp(dir), nullptr);
    directory_ = dir;
    db_path_ = (directory_ / "embedded.db").string();
  }
  void TearDown() override {
    if (!directory_.empty()) fs::remove_all(directory_);
  }
  fs::path directory_;
  std::string db_path_;
};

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

TEST_F(EmbeddedDbClientTest, RocksDbCurrentApiSmoke) {
  auto client = Ctld::MakeEmbeddedDbClient();
  ASSERT_NE(client, nullptr);
  ASSERT_TRUE(client->Init(db_path_));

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
  step->SetStepType(crane::grpc::DAEMON);
  std::vector<Ctld::StepInCtld*> steps{step.get()};
  ASSERT_TRUE(client->AppendSteps(steps));
  EXPECT_EQ(step->StepId(), kDaemonStepId);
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

  // Recovery rebuilds a missing counter from the DAEMON record as 1, the
  // same next ID stored by older versions before PRIMARY was appended.
  ASSERT_TRUE(client->ResetJobStepIdCounter(running->JobId()));
  client.reset();

  auto recovered_client = Ctld::MakeEmbeddedDbClient();
  ASSERT_NE(recovered_client, nullptr);
  ASSERT_TRUE(recovered_client->Init(db_path_));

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
  EXPECT_EQ(recovered_step->StepId(), 2);
  EXPECT_EQ(recovered_step->StepDbId(), 2);

  ASSERT_TRUE(recovered_client->PurgeEndedSteps(
      {step->StepDbId(), recovered_step->StepDbId()}));
  step_in_db.Clear();
  EXPECT_FALSE(
      recovered_client->FetchStepDataInDb(0, step->StepDbId(), &step_in_db));

  recovered_client.reset();
}

TEST_F(EmbeddedDbClientTest, RocksDbStepCountersArePerJob) {
  auto client = Ctld::MakeEmbeddedDbClient();
  ASSERT_NE(client, nullptr);
  ASSERT_TRUE(client->Init(db_path_));

  auto purged_job = MakeJob("purged-job", crane::grpc::Running);
  auto reset_job = MakeJob("reset-job", crane::grpc::Running);
  ASSERT_TRUE(client->AppendJobsToPendingAndAdvanceJobIds(
      {purged_job.get(), reset_job.get()}));

  auto purged_job_step = MakeStep(purged_job.get(), "purged-job-step");
  auto reset_job_step = MakeStep(reset_job.get(), "reset-job-step");
  ASSERT_TRUE(
      client->AppendSteps({purged_job_step.get(), reset_job_step.get()}));
  EXPECT_EQ(purged_job_step->StepId(), 2);
  EXPECT_EQ(reset_job_step->StepId(), 2);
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
  EXPECT_EQ(purged_job_step_after_purge->StepId(), purged_job_step->StepId());
  EXPECT_EQ(reset_job_step_after_reset->StepId(), reset_job_step->StepId());
  EXPECT_EQ(purged_job_step_after_purge->StepDbId(), 3);
  EXPECT_EQ(reset_job_step_after_reset->StepDbId(), 4);

  client.reset();

  client = Ctld::MakeEmbeddedDbClient();
  ASSERT_NE(client, nullptr);
  ASSERT_TRUE(client->Init(db_path_));

  auto purged_job_step_after_restart =
      MakeStep(purged_job.get(), "purged-job-step-after-restart");
  auto reset_job_step_after_restart =
      MakeStep(reset_job.get(), "reset-job-step-after-restart");
  ASSERT_TRUE(client->AppendSteps({purged_job_step_after_restart.get(),
                                   reset_job_step_after_restart.get()}));
  EXPECT_EQ(purged_job_step_after_restart->StepId(),
            purged_job_step_after_purge->StepId() + 1);
  EXPECT_EQ(reset_job_step_after_restart->StepId(),
            reset_job_step_after_reset->StepId() + 1);
  EXPECT_EQ(purged_job_step_after_restart->StepDbId(), 5);
  EXPECT_EQ(reset_job_step_after_restart->StepDbId(), 6);

  client.reset();
}

TEST_F(EmbeddedDbClientTest, ReplaysTerminalStepsAfterFailedJobCheckpoint) {
  using namespace crane::grpc;
  const auto open_db = [&] {
    auto db = Ctld::MakeEmbeddedDbClient();
    EXPECT_TRUE(db->Init(db_path_));
    return db;
  };
  auto db = open_db();
  auto job = MakeJob("batch", Running);
  job->SetFieldsByJobToCtld(job->JobToCtld());
  job->SetCranedIds({"n1"});
  job->SetPrimaryStepStatus(Invalid);
  job->SetEndTimeByUnixSecond(101);
  ASSERT_TRUE(db->AppendJobsToPendingAndAdvanceJobIds({job.get()}));
  auto daemon = MakeStep(job.get(), "daemon");
  daemon->SetStepType(DAEMON);
  daemon->SetStatus(Completing);
  auto primary = MakeStep(job.get(), "batch");
  primary->SetStepType(PRIMARY);
  primary->SetStatus(Failed);
  primary->SetExitCode(7);
  primary->SetEndTime(absl::FromUnixSeconds(110));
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
  EXPECT_EQ(finished.EndTimeInUnixSecond(), 110);
  Ctld::EmbeddedDbClient::DbSnapshot snapshot;
  ASSERT_TRUE(db->RetrieveLastSnapshot(&snapshot));
  EXPECT_TRUE(snapshot.running_queue.empty());
  ASSERT_TRUE(snapshot.final_queue.contains(job->JobDbId()));
  EXPECT_EQ(snapshot.final_queue.at(job->JobDbId()).runtime_attr().exit_code(),
            7U);
  db.reset();
}

TEST_F(EmbeddedDbClientTest, OfflineWipeKeepsOnlyGlobalIdentifiers) {
  auto client = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(client->Init(db_path_));
  ASSERT_TRUE(client->ResetNextJobId(17, 81));
  auto old_job = MakeJob("before-wipe", crane::grpc::Running);
  ASSERT_TRUE(client->AppendJobsToPendingAndAdvanceJobIds({old_job.get()}));
  auto step = MakeStep(old_job.get(), "old-step");
  ASSERT_TRUE(client->AppendSteps({step.get()}));
  ASSERT_TRUE(client->UpdateReservationInfo(0, "old-reservation", {}));
  auto array_child = MakeJob("array-child", crane::grpc::Running);
  array_child->SetArrayTaskIdentity(old_job->JobId(), 0);
  array_child->SetArrayParentDbId(old_job->JobDbId());
  ASSERT_TRUE(client->AppendJobsToPendingAndAdvanceJobIds({array_child.get()}));
  array_child->SetStatus(crane::grpc::Completed);
  Ctld::EmbeddedDbClient::TerminalBatch batch;
  auto& archived = batch.jobs.emplace_back();
  *archived.mutable_job_to_ctld() = array_child->JobToCtld();
  *archived.mutable_runtime_attr() = array_child->RuntimeAttr();
  ASSERT_TRUE(client->CommitTerminal(batch));
  client.reset();

  const auto path = db_path_ + ".rocksdb";
  ASSERT_TRUE(Ctld::RocksDbEmbeddedStore::WipeKeepingIds(path));
  ASSERT_TRUE(Ctld::RocksDbEmbeddedStore::WipeKeepingIds(path));
  client = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(client->Init(db_path_));
  crane::grpc::JobInEmbeddedDb old;
  EXPECT_FALSE(client->FetchJobDataInDb(0, old_job->JobDbId(), &old));
  crane::grpc::StepInEmbeddedDb old_step;
  EXPECT_FALSE(client->FetchStepDataInDb(0, step->StepDbId(), &old_step));
  std::unordered_map<ResvId, crane::grpc::CreateReservationRequest>
      reservations;
  ASSERT_TRUE(client->RetrieveReservationInfo(&reservations));
  EXPECT_TRUE(reservations.empty());
  std::vector<Ctld::EmbeddedDbClient::OutboxEntry> outbox;
  ASSERT_TRUE(client->ReadOutbox("", 16, &outbox));
  EXPECT_TRUE(outbox.empty());
  std::vector<Ctld::EmbeddedDbClient::ArrayChildResult> results;
  ASSERT_TRUE(client->ReadArrayResults(&results));
  EXPECT_TRUE(results.empty());
  auto next = MakeJob("after-wipe", crane::grpc::Running);
  ASSERT_TRUE(client->AppendJobsToPendingAndAdvanceJobIds({next.get()}));
  EXPECT_EQ(next->JobId(), array_child->JobId() + 1);
  EXPECT_EQ(next->JobDbId(), array_child->JobDbId() + 1);
  auto next_step = MakeStep(next.get(), "new-step");
  ASSERT_TRUE(client->AppendSteps({next_step.get()}));
  EXPECT_EQ(next_step->StepDbId(), step->StepDbId() + 1);
}

TEST_F(EmbeddedDbClientTest,
       MissingCounterAbortsOfflineWipeBeforeDeletingData) {
  auto client = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(client->Init(db_path_));
  auto job = MakeJob("survivor", crane::grpc::Pending);
  ASSERT_TRUE(client->AppendJobsToPendingAndAdvanceJobIds({job.get()}));
  client.reset();

  const auto directory = db_path_ + ".rocksdb";
  rocksdb::Options options;
  std::vector<std::string> families;
  ASSERT_TRUE(
      rocksdb::DB::ListColumnFamilies(options, directory, &families).ok());
  std::vector<rocksdb::ColumnFamilyDescriptor> descriptors;
  for (const auto& name : families) descriptors.emplace_back(name, options);
  std::vector<rocksdb::ColumnFamilyHandle*> handles;
  std::unique_ptr<rocksdb::DB> raw;
  ASSERT_TRUE(
      rocksdb::DB::Open(options, directory, descriptors, &handles, &raw).ok());
  for (auto* handle : handles) {
    if (handle->GetName() == "meta") {
      EXPECT_TRUE(raw->Delete({}, handle, "meta/next_step_db_id").ok());
    }
    EXPECT_TRUE(raw->Flush({}, handle).ok());
    EXPECT_TRUE(raw->DestroyColumnFamilyHandle(handle).ok());
  }
  raw.reset();
  ASSERT_TRUE(std::ranges::any_of(
      fs::directory_iterator(directory),
      [](const auto& entry) { return entry.path().extension() == ".sst"; }));
  EXPECT_FALSE(Ctld::RocksDbEmbeddedStore::WipeKeepingIds(directory));
  client = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(client->Init(db_path_));
  crane::grpc::JobInEmbeddedDb saved;
  ASSERT_TRUE(client->FetchJobDataInDb(0, job->JobDbId(), &saved));
  EXPECT_EQ(saved.job_to_ctld().name(), "survivor");
}

TEST_F(EmbeddedDbClientTest, RequeueAndArchiveSurviveRestart) {
  using namespace crane::grpc;
  auto db = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(db->Init(db_path_));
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
  ASSERT_TRUE(db->Init(db_path_));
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
  EXPECT_EQ(archived_step.runtime_attr().step_id(), Ctld::kPrimaryStepId + 1);
  ASSERT_TRUE(db->ConfirmOutbox({job_key, entries[0].key}));
  ASSERT_TRUE(db->ReadOutbox("", 10, &entries));
  EXPECT_TRUE(entries.empty());
  JobInEmbeddedDb active;
  ASSERT_TRUE(db->FetchJobDataInDb(0, job->JobDbId(), &active));
  EXPECT_EQ(active.runtime_attr().status(), Pending);
  EXPECT_EQ(active.runtime_attr().requeue_count(), 1);
  auto next = MakeStep(job.get(), "attempt-one");
  ASSERT_TRUE(db->AppendSteps({next.get()}));
  EXPECT_EQ(next->StepId(), Ctld::kPrimaryStepId + 1);
  db.reset();
}

TEST_F(EmbeddedDbClientTest, OfflineWipeSupportsPreOutboxColumnFamilies) {
  auto db = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(db->Init(db_path_));
  ASSERT_TRUE(db->ResetNextJobId(40, 120));
  auto old_job = MakeJob("pre-outbox-job", crane::grpc::Pending);
  ASSERT_TRUE(db->AppendJobsToPendingAndAdvanceJobIds({old_job.get()}));
  auto old_step = MakeStep(old_job.get(), "pre-outbox-step");
  ASSERT_TRUE(db->AppendSteps({old_step.get()}));
  db.reset();

  const auto directory = db_path_ + ".rocksdb";
  rocksdb::Options options;
  std::vector<std::string> families;
  ASSERT_TRUE(
      rocksdb::DB::ListColumnFamilies(options, directory, &families).ok());
  std::vector<rocksdb::ColumnFamilyDescriptor> descriptors;
  for (const auto& name : families) descriptors.emplace_back(name, options);
  std::vector<rocksdb::ColumnFamilyHandle*> handles;
  std::unique_ptr<rocksdb::DB> raw;
  ASSERT_TRUE(
      rocksdb::DB::Open(options, directory, descriptors, &handles, &raw).ok());
  for (auto* handle : handles) {
    if (handle->GetName() == "outbox" || handle->GetName() == "array_results") {
      ASSERT_TRUE(raw->DropColumnFamily(handle).ok());
    }
    ASSERT_TRUE(raw->DestroyColumnFamilyHandle(handle).ok());
  }
  raw.reset();

  ASSERT_TRUE(Ctld::RocksDbEmbeddedStore::WipeKeepingIds(directory));
  db = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(db->Init(db_path_));
  crane::grpc::JobInEmbeddedDb old;
  EXPECT_FALSE(db->FetchJobDataInDb(0, old_job->JobDbId(), &old));
  auto next = MakeJob("post-wipe-job", crane::grpc::Pending);
  ASSERT_TRUE(db->AppendJobsToPendingAndAdvanceJobIds({next.get()}));
  EXPECT_EQ(next->JobId(), old_job->JobId() + 1);
  EXPECT_EQ(next->JobDbId(), old_job->JobDbId() + 1);
  auto next_step = MakeStep(next.get(), "post-wipe-step");
  ASSERT_TRUE(db->AppendSteps({next_step.get()}));
  EXPECT_EQ(next_step->StepDbId(), old_step->StepDbId() + 1);
}

TEST_F(EmbeddedDbClientTest,
       CommitTerminalCanSkipArrayResultsForOrphanedChild) {
  auto db = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(db->Init(db_path_));
  auto child = MakeJob("orphan-child", crane::grpc::Running);
  child->SetArrayTaskIdentity(999, 0);
  child->SetArrayParentDbId(888);
  ASSERT_TRUE(db->AppendJobsToPendingAndAdvanceJobIds({child.get()}));
  child->SetStatus(crane::grpc::Failed);
  Ctld::EmbeddedDbClient::TerminalBatch batch;
  batch.record_array_results = false;
  auto& archived = batch.jobs.emplace_back();
  *archived.mutable_job_to_ctld() = child->JobToCtld();
  *archived.mutable_runtime_attr() = child->RuntimeAttr();
  ASSERT_TRUE(db->CommitTerminal(batch));

  crane::grpc::JobInEmbeddedDb active;
  EXPECT_FALSE(db->FetchJobDataInDb(0, child->JobDbId(), &active));
  std::vector<Ctld::EmbeddedDbClient::OutboxEntry> outbox;
  ASSERT_TRUE(db->ReadOutbox("", 16, &outbox));
  EXPECT_EQ(outbox.size(), 1U);
  std::vector<Ctld::EmbeddedDbClient::ArrayChildResult> results;
  ASSERT_TRUE(db->ReadArrayResults(&results));
  EXPECT_TRUE(results.empty());
}

TEST_F(EmbeddedDbClientTest, CommonStepIdsReserveDaemonAndPrimary) {
  auto db = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(db->Init(db_path_));
  auto job = MakeJob("configuring-job", crane::grpc::Configuring);
  ASSERT_TRUE(db->AppendJobsToPendingAndAdvanceJobIds({job.get()}));

  auto daemon = MakeStep(job.get(), "daemon");
  daemon->SetStepType(crane::grpc::DAEMON);
  daemon->SetJobDbId(job->JobDbId());
  ASSERT_TRUE(db->AppendSteps({daemon.get()}));
  EXPECT_EQ(daemon->StepId(), kDaemonStepId);

  // A common step submitted before primary creation must skip primary ID 1.
  auto early_common = MakeStep(job.get(), "early-common");
  early_common->SetJobDbId(job->JobDbId());
  ASSERT_TRUE(db->AppendSteps({early_common.get()}));
  EXPECT_EQ(early_common->StepId(), Ctld::kPrimaryStepId + 1);

  auto primary = MakeStep(job.get(), "primary");
  primary->SetStepType(crane::grpc::PRIMARY);
  primary->SetStepId(Ctld::kPrimaryStepId);
  primary->SetJobDbId(job->JobDbId());
  primary->SetStatus(crane::grpc::Running);
  Ctld::EmbeddedDbClient::TerminalBatch primary_batch;
  primary_batch.new_primaries.push_back(primary.get());
  ASSERT_TRUE(db->CommitTerminal(primary_batch));
  EXPECT_EQ(primary->StepId(), Ctld::kPrimaryStepId);
  EXPECT_GT(primary->StepDbId(), 0);

  auto late_common = MakeStep(job.get(), "late-common");
  late_common->SetJobDbId(job->JobDbId());
  ASSERT_TRUE(db->AppendSteps({late_common.get()}));
  EXPECT_EQ(late_common->StepId(), Ctld::kPrimaryStepId + 2);
}

TEST_F(EmbeddedDbClientTest, FailedAppendStepsDoesNotPublishStepIds) {
  class FaultyStore final : public Ctld::RocksDbEmbeddedStore {
   public:
    bool fail_next_write{false};

   protected:
    bool WriteBatch_(rocksdb::WriteBatch* batch,
                     std::string_view op_name) override {
      if (fail_next_write) {
        fail_next_write = false;
        return false;
      }
      return Ctld::RocksDbEmbeddedStore::WriteBatch_(batch, op_name);
    }
  };

  FaultyStore db;
  ASSERT_TRUE(db.Init(db_path_));
  auto rejected_job = MakeJob("failed-job-append", crane::grpc::Pending);
  db.fail_next_write = true;
  EXPECT_FALSE(
      db.AppendJobsToPendingAndAdvanceJobIds({rejected_job.get()}, {}));
  EXPECT_EQ(rejected_job->JobId(), 0U);
  EXPECT_EQ(rejected_job->JobDbId(), 0);
  EXPECT_EQ(rejected_job->RuntimeAttr().job_id(), 0U);
  EXPECT_EQ(rejected_job->RuntimeAttr().job_db_id(), 0);

  auto failed_job = MakeJob("failed-alloc", crane::grpc::Configuring);
  auto live_job = MakeJob("live-job", crane::grpc::Running);
  ASSERT_TRUE(db.AppendJobsToPendingAndAdvanceJobIds(
      {failed_job.get(), live_job.get()}, {}));
  EXPECT_EQ(failed_job->JobId(), 1U);
  EXPECT_EQ(failed_job->JobDbId(), 1);
  EXPECT_EQ(live_job->JobId(), 2U);
  EXPECT_EQ(live_job->JobDbId(), 2);

  auto failed_daemon = MakeStep(failed_job.get(), "failed-daemon");
  failed_daemon->SetStepType(crane::grpc::DAEMON);
  failed_daemon->SetJobDbId(failed_job->JobDbId());
  db.fail_next_write = true;
  EXPECT_FALSE(db.AppendSteps({failed_daemon.get()}));
  EXPECT_EQ(failed_daemon->StepDbId(), 0);
  EXPECT_EQ(failed_daemon->RuntimeAttr().step_db_id(), 0);

  auto live_daemon = MakeStep(live_job.get(), "live-daemon");
  live_daemon->SetStepType(crane::grpc::DAEMON);
  live_daemon->SetJobDbId(live_job->JobDbId());
  ASSERT_TRUE(db.AppendSteps({live_daemon.get()}));
  EXPECT_EQ(live_daemon->StepDbId(), 1);
  EXPECT_EQ(failed_daemon->StepDbId(), 0);

  crane::grpc::StepInEmbeddedDb saved;
  ASSERT_TRUE(db.FetchStepDataInDb(0, live_daemon->StepDbId(), &saved));
  EXPECT_EQ(saved.step_to_ctld().job_id(), live_job->JobId());
}

TEST_F(EmbeddedDbClientTest, RetrieveStepInfoIgnoresStaleAttemptSteps) {
  using namespace crane::grpc;
  auto db = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(db->Init(db_path_));
  auto job = MakeJob("requeued-job", Running);
  ASSERT_TRUE(db->AppendJobsToPendingAndAdvanceJobIds({job.get()}));

  auto daemon = MakeStep(job.get(), "daemon-0");
  daemon->SetStepType(DAEMON);
  daemon->SetJobDbId(job->JobDbId());
  auto common1 = MakeStep(job.get(), "common-0a");
  common1->SetJobDbId(job->JobDbId());
  auto common2 = MakeStep(job.get(), "common-0b");
  common2->SetJobDbId(job->JobDbId());
  ASSERT_TRUE(db->AppendSteps({daemon.get(), common1.get(), common2.get()}));
  EXPECT_EQ(common2->StepId(), Ctld::kPrimaryStepId + 2);

  // Requeue job to attempt 1 (deletes NextStepIdKey) while leaving attempt-0
  // steps behind, simulating a crash before old-step cleanup.
  job->SetStatus(Failed);
  Ctld::EmbeddedDbClient::TerminalBatch requeue_batch;
  auto& archived = requeue_batch.jobs.emplace_back();
  *archived.mutable_job_to_ctld() = job->JobToCtld();
  *archived.mutable_runtime_attr() = job->RuntimeAttr();
  job->ResetForRequeue();
  requeue_batch.successors.emplace(job->JobDbId(), job->RuntimeAttr());
  ASSERT_TRUE(db->CommitTerminal(requeue_batch));
  db.reset();

  // Reopen and scan steps: stale attempt-0 steps must not rebuild the counter.
  db = Ctld::MakeEmbeddedDbClient();
  ASSERT_TRUE(db->Init(db_path_));
  Ctld::EmbeddedDbClient::StepDbSnapshot step_snapshot;
  ASSERT_TRUE(db->RetrieveStepInfo(&step_snapshot));
  ASSERT_TRUE(step_snapshot.steps.contains(job->JobId()));

  auto next_daemon = MakeStep(job.get(), "daemon-1");
  next_daemon->SetStepType(DAEMON);
  next_daemon->SetJobDbId(job->JobDbId());
  next_daemon->SetRequeueCount(1);
  auto next_common = MakeStep(job.get(), "common-1");
  next_common->SetJobDbId(job->JobDbId());
  next_common->SetRequeueCount(1);
  ASSERT_TRUE(db->AppendSteps({next_daemon.get(), next_common.get()}));
  EXPECT_EQ(next_daemon->StepId(), kDaemonStepId);
  EXPECT_EQ(next_common->StepId(), Ctld::kPrimaryStepId + 1);
}

}  // namespace
