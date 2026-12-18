// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <absl/cleanup/cleanup.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <future>
#include <limits>
#include <list>
#include <set>
#include <string>
#include <thread>

#include "Array.h"
#include "Database/EmbeddedDbClient.h"
#include "Database/RocksDbEmbeddedStore.h"
// Test the production helpers without exporting them or replacing dependencies.
#include "RpcService/CtldGrpcServer.cpp"
#include "google/protobuf/util/message_differencer.h"
#include "protos/Crane.pb.h"

namespace {
using crane::grpc::JobInfo;
using crane::grpc::QUERY_VISIBILITY_DETAILS;
using crane::grpc::QUERY_VISIBILITY_PUBLIC;
using Ctld::BuildJobQueryReply;
using Ctld::ProjectJobForQuery;
constexpr char kPrivate[] = "private-query-test-marker";

TEST(JobSubmission, ValidatesSubmittedSignalFields) {
  Ctld::JobScheduler scheduler;
  using crane::grpc::Signal;
  struct TestCase {
    int number;
    uint32_t seconds;
    Signal::SignalFlag flag;
    crane::grpc::JobType type;
    const char* error;
  };
  const TestCase cases[] = {
      {0, 0, Signal::NONE, crane::grpc::Batch, "number"},
      {-1, 0, Signal::NONE, crane::grpc::Batch, "number"},
      {999, 3, Signal::NONE, crane::grpc::Batch, "number"},
      {32, 0, Signal::NONE, crane::grpc::Batch, "number"},
      {33, 0, Signal::NONE, crane::grpc::Batch, "number"},
      {10, 65536, Signal::RESERVATION_OVERLAP, crane::grpc::Interactive,
       "time"},
      {10, 0, static_cast<Signal::SignalFlag>(3), crane::grpc::Batch, "flag"},
      {10, 60, Signal::BATCH_ONLY, crane::grpc::Interactive, "B:"},
      {17, 0, Signal::BATCH_ONLY, crane::grpc::Batch, nullptr},
      {34, 65535, Signal::RESERVATION_OVERLAP, crane::grpc::Interactive,
       nullptr},
      {64, 60, Signal::NONE, crane::grpc::Batch, nullptr},
  };
  crane::grpc::JobToCtld request;
  // The invalid UID stops requests that pass signal validation before
  // the scheduler needs account or partition state.
  request.set_uid(std::numeric_limits<uid_t>::max());
  request.add_gids(::getgid());
  for (const auto& test : cases) {
    request.set_type(test.type);
    request.clear_signals();
    auto* signal = request.add_signals();
    signal->set_signal_number(test.number);
    signal->set_signal_time(test.seconds);
    signal->set_signal_flag(test.flag);
    SCOPED_TRACE(request.ShortDebugString());

    auto job = std::make_unique<Ctld::JobInCtld>();
    job->SetFieldsByJobToCtld(request);
    auto result = scheduler.SubmitJobToScheduler(std::move(job));
    ASSERT_FALSE(result);
    if (test.error) {
      EXPECT_EQ(result.error().code(), CraneErrCode::ERR_INVALID_PARAM);
      EXPECT_NE(result.error().description().find("Invalid --signal"),
                std::string::npos);
      EXPECT_NE(result.error().description().find(test.error),
                std::string::npos);
    } else {
      EXPECT_EQ(result.error().code(), CraneErrCode::ERR_INVALID_UID);
    }
  }

  request.clear_signals();
  auto job = std::make_unique<Ctld::JobInCtld>();
  job->SetFieldsByJobToCtld(request);
  auto result = scheduler.SubmitJobToScheduler(std::move(job));
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), CraneErrCode::ERR_INVALID_UID);
}

TEST(JobSubmission, RpcRejectsInvalidSignalsBeforeAdmission) {
  ASSERT_EQ(g_job_scheduler, nullptr);
  const bool was_ready = g_runtime_status.srv_ready.exchange(true);
  absl::Cleanup reset = [was_ready] {
    g_runtime_status.srv_ready.store(was_ready);
    g_job_scheduler.reset();
  };
  g_job_scheduler = std::make_unique<Ctld::JobScheduler>();
  Ctld::CraneCtldServiceImpl service(nullptr);

  crane::grpc::SubmitBatchJobRequest request;
  auto* job = request.mutable_job();
  job->set_type(crane::grpc::Batch);
  job->set_uid(std::numeric_limits<uid_t>::max());
  job->add_gids(::getgid());
  job->add_signals()->set_signal_number(999);

  grpc::ServerContext context;
  crane::grpc::SubmitBatchJobReply reply;
  ASSERT_TRUE(service.SubmitBatchJob(&context, &request, &reply).ok());
  EXPECT_FALSE(reply.ok());
  EXPECT_EQ(reply.code(), CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_NE(reply.reason().find("Invalid --signal number 999"),
            std::string::npos);

  crane::grpc::SubmitBatchJobsRequest repeated;
  *repeated.mutable_job() = *job;
  repeated.set_count(2);
  grpc::ServerContext repeated_context;
  crane::grpc::SubmitBatchJobsReply repeated_reply;
  ASSERT_TRUE(
      service.SubmitBatchJobs(&repeated_context, &repeated, &repeated_reply)
          .ok());
  ASSERT_EQ(repeated_reply.job_id_list_size(), 2);
  ASSERT_EQ(repeated_reply.code_list_size(), 2);
  for (int i = 0; i < 2; ++i) {
    EXPECT_EQ(repeated_reply.job_id_list(i), 0);
    EXPECT_EQ(repeated_reply.code_list(i), CraneErrCode::ERR_INVALID_PARAM);
  }

  repeated.set_count(1);
  repeated.mutable_job()->mutable_array_spec();
  grpc::ServerContext array_context;
  crane::grpc::SubmitBatchJobsReply array_reply;
  ASSERT_TRUE(
      service.SubmitBatchJobs(&array_context, &repeated, &array_reply).ok());
  ASSERT_EQ(array_reply.job_id_list_size(), 1);
  ASSERT_EQ(array_reply.code_list_size(), 1);
  EXPECT_EQ(array_reply.job_id_list(0), 0);
  EXPECT_EQ(array_reply.code_list(0), CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_EQ(g_job_scheduler->PendingQueueSize(), 0);
}

class ArrayChildQueryTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_EQ(g_embedded_db_client, nullptr);
    char path[] = "/tmp/crane-array-query-XXXXXX";
    ASSERT_NE(::mkdtemp(path), nullptr);
    db_dir_ = path;
    g_embedded_db_client = Ctld::MakeEmbeddedDbClient();
    ASSERT_TRUE(g_embedded_db_client->Init((db_dir_ / "jobs").string()));
  }

  void TearDown() override {
    g_embedded_db_client.reset();
    if (!db_dir_.empty()) std::filesystem::remove_all(db_dir_);
  }

  std::filesystem::path db_dir_;
};

TEST_F(ArrayChildQueryTest,
       MaterializedChildDoesNotInheritParentSchedulingGates) {
  crane::grpc::JobToCtld submission;
  submission.set_type(crane::grpc::Batch);
  submission.set_uid(::getuid());
  submission.set_hold(true);
  auto* dependency = submission.mutable_dependencies()->add_deps();
  dependency->set_job_id(41);
  dependency->set_type(crane::grpc::AFTER_OK);
  submission.mutable_time_limit()->set_seconds(300);
  submission.mutable_array_spec()->set_start(1);
  submission.mutable_array_spec()->set_end(2);

  Ctld::JobInCtld parent;
  parent.SetFieldsByJobToCtld(submission);
  parent.SetStatus(crane::grpc::Pending);
  ASSERT_TRUE(
      g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds({&parent}));
  Ctld::ArrayManager arrays;
  arrays.RegisterParent(&parent);

  // Release changes runtime state; the original submission remains held.
  parent.SetHeld(false);
  ASSERT_TRUE(parent.JobToCtld().hold());
  for (uint32_t task_id : {1U, 2U}) {
    auto child = arrays.MaterializeChildForAllocation(&parent, absl::Now());
    ASSERT_NE(child, nullptr);
    EXPECT_EQ(child->ArrayTaskId(), task_id);

    JobInfo info;
    child->SetFieldsOfJobInfo(&info);
    EXPECT_FALSE(info.held());
    EXPECT_FALSE(child->RuntimeAttr().held());
    EXPECT_FALSE(child->JobToCtld().hold());
    EXPECT_FALSE(child->JobToCtld().has_array_spec());
    EXPECT_TRUE(parent.JobToCtld().hold());
    EXPECT_TRUE(child->Dependencies().deps.empty());
    EXPECT_TRUE(child->JobToCtld().dependencies().deps().empty());

    crane::grpc::JobInEmbeddedDb stored;
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, child->JobDbId(), &stored));
    EXPECT_FALSE(stored.runtime_attr().held());
    EXPECT_FALSE(stored.job_to_ctld().hold());
    EXPECT_FALSE(stored.job_to_ctld().has_array_spec());
    Ctld::JobInCtld recovered;
    recovered.SetFieldsByJobToCtld(stored.job_to_ctld());
    recovered.SetFieldsByRuntimeAttrOfJob(stored.runtime_attr());
    recovered.SetFieldsOfJobInfo(&info);
    EXPECT_FALSE(info.held());
    EXPECT_TRUE(recovered.IsArrayChild());
    EXPECT_TRUE(recovered.Dependencies().deps.empty());
    child->ResetForRequeue();
    EXPECT_TRUE(child->Dependencies().deps.empty());
  }
}

void AddUnknown(google::protobuf::Message* message) {
  message->GetReflection()->MutableUnknownFields(message)->AddLengthDelimited(
      12345, kPrivate);
}

JobInfo MakeJob(uint32_t id = 71, uint32_t owner = 1001,
                uint32_t priority = 9) {
  JobInfo job;
  job.set_job_id(id);
  job.set_uid(owner);
  job.set_gid(100);
  job.set_name("public-job");
  job.set_type(crane::grpc::Container);
  job.set_username("alice");
  job.set_account("shared-account");
  job.set_partition("cpu");
  job.set_qos("normal");
  job.set_reservation("resv");
  job.set_wckey("project");
  job.set_node_num(2);
  job.set_ntasks(8);
  job.set_status(crane::grpc::Running);
  job.set_priority(priority);
  job.set_held(true);
  job.set_exit_code(3);
  job.set_requeue_count(2);
  job.set_requeue_if_failed(true);
  job.set_exclusive(true);
  job.set_submit_hostname("login");
  job.add_req_nodes("node1");
  job.add_exclude_nodes("node2");
  job.add_execution_node("node1");
  job.set_craned_list("node1");
  auto* request = job.mutable_requested_licenses();
  request->set_any_of(true);
  auto* entry = request->add_entries();
  entry->set_key("first-license");
  entry->set_count(1);
  entry = request->add_entries();
  entry->set_key("test-license");
  entry->set_count(2);
  job.mutable_time_limit()->set_seconds(3600);
  job.mutable_start_time()->set_seconds(100);
  job.mutable_end_time()->set_seconds(200);
  job.mutable_submit_time()->set_seconds(50);
  job.mutable_elapsed_time()->set_seconds(100);
  job.mutable_deadline_time()->set_seconds(300);
  auto* res = job.mutable_req_total_res_view();
  res->set_cpu_count(8);
  res->set_memory_bytes(1024);
  res->set_memory_sw_bytes(2048);
  auto& gres = (*res->mutable_gres_map()->mutable_name_gres_map())["gpu"];
  gres.set_total(2);
  (*gres.mutable_specified())["test-gpu"] = 2;
  *job.mutable_allocated_res_view() = *res;
  job.mutable_array_spec()->set_start(1);
  job.mutable_array_spec()->set_end(10);
  job.mutable_array_spec()->set_stride(2);
  job.mutable_array_spec()->set_max_concurrent(3);
  job.mutable_array_task()->set_array_job_id(70);
  job.mutable_array_task()->set_task_id(1);
  auto* dependency = job.mutable_dependency_status();
  dependency->set_is_or(true);
  dependency->mutable_ready_time()->set_seconds(500);
  auto* condition = dependency->add_pending();
  condition->set_job_id(69);
  condition->set_type(crane::grpc::AFTER_OK);
  condition->set_delay_seconds(60);
  job.mutable_io_meta()->set_output_file_pattern(kPrivate);
  job.mutable_submitted_size()->set_tasks_per_node(2);
  job.set_memory_per_cpu(128);
  job.add_scheduled_nodes("node2");
  *job.mutable_gres_per_node() = res->gres_map();
  (*job.mutable_licenses_count())["test-license"] = 2;
  job.set_cmd_line(kPrivate);
  job.set_cwd(kPrivate);
  job.set_extra_attr(kPrivate);
  (*job.mutable_env())[kPrivate] = kPrivate;
  job.mutable_pod_meta()->set_name(kPrivate);

  auto* step = job.add_step_info_list();
  step->set_job_id(job.job_id());
  step->set_step_id(1);
  step->set_uid(job.uid());
  step->add_gid(100);
  step->set_type(crane::grpc::Container);
  step->set_name("public-step");
  step->set_status(crane::grpc::Running);
  step->set_node_num(2);
  step->set_ntasks(8);
  step->set_held(true);
  step->set_exit_code(3);
  step->set_craned_list("node1");
  step->add_execution_node("node1");
  step->add_req_nodes("node1");
  step->add_exclude_nodes("node2");
  *step->mutable_req_total_res_view() = *res;
  *step->mutable_allocated_res_view() = *res;
  *step->mutable_time_limit() = job.time_limit();
  *step->mutable_start_time() = job.start_time();
  *step->mutable_end_time() = job.end_time();
  *step->mutable_submit_time() = job.submit_time();
  *step->mutable_elapsed_time() = job.elapsed_time();
  *step->mutable_deadline_time() = job.deadline_time();
  *step->mutable_io_meta() = job.io_meta();
  *step->mutable_gres_per_node() = job.gres_per_node();
  step->set_cmd_line(kPrivate);
  step->set_cwd(kPrivate);
  step->set_extra_attr(kPrivate);
  auto* container = step->mutable_container_meta();
  container->set_command(kPrivate);
  container->add_args(kPrivate);
  container->set_workdir(kPrivate);
  (*container->mutable_env())[kPrivate] = kPrivate;
  (*container->mutable_mounts())[kPrivate] = kPrivate;
  (*container->mutable_labels())[kPrivate] = kPrivate;
  (*container->mutable_annotations())[kPrivate] = kPrivate;
  container->mutable_image()->set_image("test-image");
  container->mutable_image()->set_username(kPrivate);
  container->mutable_image()->set_password(kPrivate);
  return job;
}

TEST(JobQuery, PublicViewPreservesEveryKnownSummaryField) {
  const auto source = MakeJob();
  auto expected = source;
  expected.clear_cmd_line();
  expected.clear_cwd();
  expected.clear_env();
  expected.clear_extra_attr();
  expected.clear_pod_meta();
  expected.clear_io_meta();
  expected.set_query_visibility(QUERY_VISIBILITY_PUBLIC);
  for (auto& step : *expected.mutable_step_info_list()) {
    step.clear_cmd_line();
    step.clear_cwd();
    step.clear_extra_attr();
    step.clear_io_meta();
    step.mutable_container_meta()->Clear();
    step.set_query_visibility(QUERY_VISIBILITY_PUBLIC);
  }
  const auto result = ProjectJobForQuery(source, 1002, false);
  EXPECT_TRUE(
      google::protobuf::util::MessageDifferencer::Equals(expected, result));
  EXPECT_EQ(result.SerializeAsString().find(kPrivate), std::string::npos);
}

TEST(JobQuery, PublicQueueExposesOnlyQueueFields) {
  auto source = MakeJob();
  source.set_script_path("/tmp/script.sh");
  source.set_requeue_eligible(false);
  source.set_extra_attr(R"({"comment":"public","other":"private"})");
  for (auto caller :
       {std::optional<uint32_t>(1002), std::optional<uint32_t>()}) {
    auto result = ProjectJobForQuery(source, caller, false, true);
    EXPECT_EQ(result.script_path(), "/tmp/script.sh");
    EXPECT_EQ(result.cwd(), source.cwd());
    EXPECT_EQ(result.cmd_line(), source.cmd_line());
    EXPECT_EQ(result.extra_attr(), R"({"comment":"public"})");
    EXPECT_EQ(result.io_meta().output_file_pattern(),
              source.io_meta().output_file_pattern());
    EXPECT_TRUE(result.has_requeue_eligible());
    EXPECT_FALSE(result.requeue_eligible());
    EXPECT_TRUE(result.env().empty());
    EXPECT_FALSE(result.has_pod_meta());
    const auto& step = result.step_info_list(0);
    EXPECT_TRUE(step.cmd_line().empty());
    EXPECT_EQ(step.cwd(), source.step_info_list(0).cwd());
    EXPECT_EQ(step.io_meta().output_file_pattern(),
              source.step_info_list(0).io_meta().output_file_pattern());
    EXPECT_FALSE(step.container_meta().has_image());
    auto native = ProjectJobForQuery(source, caller, false);
    EXPECT_FALSE(native.has_script_path());
    EXPECT_TRUE(native.cwd().empty());
    EXPECT_TRUE(native.extra_attr().empty());
  }
}

TEST(JobQuery, OwnerAndAdministratorRetainDetailsExceptPassword) {
  const auto source = MakeJob();
  auto expected = source;
  expected.set_query_visibility(QUERY_VISIBILITY_DETAILS);
  expected.mutable_step_info_list(0)->set_query_visibility(
      QUERY_VISIBILITY_DETAILS);
  expected.mutable_step_info_list(0)
      ->mutable_container_meta()
      ->mutable_image()
      ->clear_password();
  for (const auto uid : {1001U, 0U, 2000U}) {
    const auto result = ProjectJobForQuery(source, uid, uid != 1001);
    EXPECT_TRUE(
        google::protobuf::util::MessageDifferencer::Equals(expected, result));
  }
  EXPECT_EQ(source.step_info_list(0).container_meta().image().password(),
            kPrivate);
}

TEST(JobQuery, UnauthenticatedClaimsCannotReadDetailsEvenForRoot) {
  auto source = MakeJob();
  source.set_uid(0);
  for (const bool claimed_admin : {false, true}) {
    const auto result = ProjectJobForQuery(source, std::nullopt, claimed_admin);
    EXPECT_EQ(result.query_visibility(), QUERY_VISIBILITY_PUBLIC);
    EXPECT_EQ(result.SerializeAsString().find(kPrivate), std::string::npos);
  }
}

TEST(JobQuery, StepsRequireParentAndStepOwnership) {
  auto source = MakeJob();
  source.mutable_step_info_list(0)->set_uid(1002);
  auto result = ProjectJobForQuery(source, 1001, false);
  EXPECT_EQ(result.query_visibility(), QUERY_VISIBILITY_DETAILS);
  EXPECT_EQ(result.step_info_list(0).query_visibility(),
            QUERY_VISIBILITY_PUBLIC);
  EXPECT_TRUE(result.step_info_list(0).cwd().empty());
  result = ProjectJobForQuery(source, 1002, false);
  EXPECT_EQ(result.query_visibility(), QUERY_VISIBILITY_PUBLIC);
  EXPECT_EQ(result.step_info_list(0).query_visibility(),
            QUERY_VISIBILITY_PUBLIC);
  result = ProjectJobForQuery(source, 0, true);
  EXPECT_EQ(result.step_info_list(0).query_visibility(),
            QUERY_VISIBILITY_DETAILS);
  EXPECT_TRUE(
      result.step_info_list(0).container_meta().image().password().empty());
}

TEST(JobQuery, UnknownNestedFieldsCannotLeakOrAlterSource) {
  auto source = MakeJob();
  AddUnknown(&source);
  AddUnknown(source.mutable_start_time());
  AddUnknown(source.mutable_req_total_res_view());
  AddUnknown(source.mutable_req_total_res_view()->mutable_gres_map());
  AddUnknown(&(*source.mutable_req_total_res_view()
                    ->mutable_gres_map()
                    ->mutable_name_gres_map())["gpu"]);
  AddUnknown(source.mutable_gres_per_node());
  AddUnknown(source.mutable_step_info_list(0)->mutable_gres_per_node());
  AddUnknown(source.mutable_array_spec());
  AddUnknown(source.mutable_array_task());
  AddUnknown(source.mutable_submitted_size());
  AddUnknown(source.mutable_requested_licenses());
  AddUnknown(source.mutable_requested_licenses()->mutable_entries(0));
  AddUnknown(source.mutable_dependency_status()->mutable_pending(0));
  AddUnknown(source.mutable_dependency_status()->mutable_ready_time());
  AddUnknown(source.mutable_step_info_list(0));
  AddUnknown(source.mutable_step_info_list(0)->mutable_container_meta());
  const auto before = source;
  const auto public_view = ProjectJobForQuery(source, 1002, false);
  EXPECT_EQ(public_view.SerializeAsString().find(kPrivate), std::string::npos);
  const auto details = ProjectJobForQuery(source, 1001, false);
  EXPECT_EQ(details.cwd(), kPrivate);
  EXPECT_TRUE(
      google::protobuf::util::MessageDifferencer::Equals(before, source));
}

TEST(JobQuery, PreservesOneofAndOptionalPresence) {
  auto source = MakeJob();
  source.set_pending_reason("Resources");
  source.mutable_dependency_status()->set_infinite_future(false);
  source.mutable_array_spec()->clear_stride();
  source.mutable_array_spec()->clear_max_concurrent();
  auto result = ProjectJobForQuery(source, 1002, false);
  EXPECT_TRUE(result.has_pending_reason());
  EXPECT_FALSE(result.has_craned_list());
  EXPECT_TRUE(result.dependency_status().has_infinite_future());
  EXPECT_FALSE(result.dependency_status().infinite_future());
  EXPECT_FALSE(result.array_spec().has_stride());
  EXPECT_FALSE(result.array_spec().has_max_concurrent());
  source.mutable_dependency_status()->set_infinite_past(true);
  result = ProjectJobForQuery(source, 1002, false);
  EXPECT_TRUE(result.dependency_status().has_infinite_past());
}

TEST(JobQuery, ContainerKindSurvivesRedactionWithoutIncludingHostScripts) {
  for (const auto kind : {crane::grpc::PRIMARY, crane::grpc::COMMON}) {
    for (const bool has_container : {false, true}) {
      auto source = MakeJob();
      auto* step = source.mutable_step_info_list(0);
      step->set_step_type(kind);
      if (!has_container) step->clear_container_meta();
      for (const auto uid : {1001U, 1002U}) {
        const auto result = ProjectJobForQuery(source, uid, false);
        JobInfo parsed;
        ASSERT_TRUE(parsed.ParseFromString(result.SerializeAsString()));
        EXPECT_EQ(parsed.step_info_list(0).has_container_meta(), has_container);
        if (uid == 1002)
          EXPECT_EQ(parsed.step_info_list(0).container_meta().ByteSizeLong(),
                    0);
      }
    }
  }
}

TEST(JobQuery, CallerUidPresenceIsDifferentFromRoot) {
  crane::grpc::QueryJobsInfoRequest request;
  EXPECT_FALSE(request.has_uid());
  request.set_uid(0);
  crane::grpc::QueryJobsInfoRequest parsed;
  ASSERT_TRUE(parsed.ParseFromString(request.SerializeAsString()));
  EXPECT_TRUE(parsed.has_uid());
  EXPECT_EQ(parsed.uid(), 0);
}

TEST(JobQuery, ReplySortsLimitsAndRedactsEveryReturnedJob) {
  std::unordered_map<job_id_t, JobInfo> jobs{{1, MakeJob(1, 1002, 5)},
                                             {2, MakeJob(2, 1002, 9)},
                                             {3, MakeJob(3, 1002, 100)}};
  jobs.at(1).set_status(crane::grpc::Pending);
  jobs.at(2).set_status(crane::grpc::Pending);
  const auto reply = BuildJobQueryReply(jobs, 2, 1001, false);
  ASSERT_TRUE(reply.ok());
  ASSERT_EQ(reply.job_info_list_size(), 2);
  EXPECT_TRUE(reply.has_more());
  EXPECT_EQ(reply.job_info_list(0).job_id(), 2);
  EXPECT_EQ(reply.job_info_list(1).job_id(), 1);
  EXPECT_EQ(reply.SerializeAsString().find(kPrivate), std::string::npos);
  for (const auto& job : reply.job_info_list()) {
    EXPECT_EQ(job.query_visibility(), QUERY_VISIBILITY_PUBLIC);
    ASSERT_EQ(job.step_info_list_size(), 1);
    EXPECT_EQ(job.step_info_list(0).query_visibility(),
              QUERY_VISIBILITY_PUBLIC);
  }
}

TEST(JobQuery, SequentialCallerViewsPreserveSourceRecords) {
  const std::unordered_map<job_id_t, JobInfo> jobs{{1, MakeJob(1, 1001, 2)},
                                                   {2, MakeJob(2, 1002, 1)}};
  const auto first = jobs.at(1).SerializeAsString();
  const auto second = jobs.at(2).SerializeAsString();
  for (uint32_t uid : {1001U, 1002U}) {
    const auto reply = BuildJobQueryReply(jobs, 2, uid, false);
    ASSERT_TRUE(reply.ok());
    ASSERT_EQ(reply.job_info_list_size(), 2);
    EXPECT_FALSE(reply.has_more());
    for (const auto& job : reply.job_info_list()) {
      const bool owner = job.uid() == uid;
      EXPECT_EQ(job.cmd_line(), owner ? kPrivate : "");
      EXPECT_EQ(job.query_visibility(),
                owner ? QUERY_VISIBILITY_DETAILS : QUERY_VISIBILITY_PUBLIC);
      ASSERT_EQ(job.step_info_list_size(), 1);
      const auto& step = job.step_info_list(0);
      EXPECT_EQ(step.cmd_line(), owner ? kPrivate : "");
      EXPECT_TRUE(step.container_meta().image().password().empty());
    }
  }
  EXPECT_EQ(jobs.at(1).SerializeAsString(), first);
  EXPECT_EQ(jobs.at(2).SerializeAsString(), second);
}

TEST(JobQuery, ReplyRedactsCompletedJobsAndMergedSteps) {
  auto running = MakeJob(1);
  auto* finished_step = running.add_step_info_list();
  *finished_step = running.step_info_list(0);
  finished_step->set_step_id(7);
  finished_step->set_status(crane::grpc::Completed);
  auto completed = MakeJob(2);
  completed.set_status(crane::grpc::Completed);
  const auto reply =
      BuildJobQueryReply({{1, running}, {2, completed}}, 2, 1002, false);
  ASSERT_TRUE(reply.ok());
  ASSERT_EQ(reply.job_info_list_size(), 2);
  ASSERT_EQ(reply.job_info_list(0).step_info_list_size(), 2);
  EXPECT_EQ(reply.job_info_list(0).step_info_list(1).step_id(), 7);
  EXPECT_EQ(reply.job_info_list(1).status(), crane::grpc::Completed);
  EXPECT_EQ(reply.SerializeAsString().find(kPrivate), std::string::npos);
}

TEST(JobQuery, EmptyReplyIsSuccessfulWithoutExtraMetadata) {
  const auto reply =
      BuildJobQueryReply({}, kDefaultQueryJobNumLimit, std::nullopt, false);
  EXPECT_TRUE(reply.ok());
  EXPECT_FALSE(reply.has_more());
  EXPECT_TRUE(reply.job_info_list().empty());
  EXPECT_EQ(crane::grpc::QueryJobsInfoReply::descriptor()->field_count(), 3);
}

TEST(JobQuery, RpcRejectsNotReadyAndMissingUidWithoutReturningStaleData) {
  Ctld::CraneCtldServiceImpl service(nullptr);
  grpc::ServerContext context;
  crane::grpc::QueryJobsInfoRequest request;
  crane::grpc::QueryJobsInfoReply reply;
  const bool was_ready = g_runtime_status.srv_ready.load();
  // Both failures precede authentication and any scheduler/database access.
  for (bool ready : {false, true}) {
    g_runtime_status.srv_ready = ready;
    reply.set_ok(true);
    *reply.add_job_info_list() = MakeJob();
    const auto status = service.QueryJobsInfo(&context, &request, &reply);
    EXPECT_EQ(status.error_code(), ready ? grpc::StatusCode::INVALID_ARGUMENT
                                         : grpc::StatusCode::UNAVAILABLE);
    EXPECT_FALSE(reply.ok());
    EXPECT_TRUE(reply.job_info_list().empty());
  }
  g_runtime_status.srv_ready = was_ready;
}

TEST(JobQuery, PublicQueueDetailsRequireLiveQueue) {
  Ctld::CraneCtldServiceImpl service(nullptr);
  grpc::ServerContext context;
  crane::grpc::QueryJobsInfoRequest request;
  crane::grpc::QueryJobsInfoReply reply;
  request.set_uid(1001);
  request.set_include_public_queue_details(true);
  const bool was_ready = g_runtime_status.srv_ready.exchange(true);
  for (auto mode : {crane::grpc::QUERY_JOBS_INFO_QUEUE,
                    crane::grpc::QUERY_JOBS_INFO_ACCOUNTING}) {
    request.set_mode(mode);
    request.set_option_include_completed_jobs(
        mode == crane::grpc::QUERY_JOBS_INFO_QUEUE);
    EXPECT_EQ(service.QueryJobsInfo(&context, &request, &reply).error_code(),
              grpc::StatusCode::INVALID_ARGUMENT);
  }
  g_runtime_status.srv_ready = was_ready;
}

TEST(JobQuery, DetailedStatesRequireCallerAndCountsCannotProbeIndividualJobs) {
  Ctld::CraneCtldServiceImpl service(nullptr);
  grpc::ServerContext context;
  crane::grpc::QueryJobStatesRequest request;
  crane::grpc::QueryJobStatesReply reply;
  const bool was_ready = g_runtime_status.srv_ready.exchange(true);
  absl::Cleanup restore_ready = [&] { g_runtime_status.srv_ready = was_ready; };
  EXPECT_EQ(service.QueryJobStates(&context, &request, &reply).error_code(),
            grpc::StatusCode::INVALID_ARGUMENT);
  request.set_count_only(true);
  request.add_filter_job_ids()->set_job_id(2);
  EXPECT_EQ(service.QueryJobStates(&context, &request, &reply).error_code(),
            grpc::StatusCode::INVALID_ARGUMENT);
}

TEST(JobQuery, EffectiveStateUsesTheSameObservationTimeForLiveRecords) {
  Ctld::JobInCtld job{};
  const auto deadline = absl::FromUnixSeconds(100);
  job.SetEndTime(deadline);
  for (auto state : {crane::grpc::Running, crane::grpc::Configuring}) {
    job.SetStatus(state);
    EXPECT_EQ(job.QueryState(deadline), state);
    EXPECT_EQ(job.QueryState(deadline + absl::Seconds(1)),
              crane::grpc::Completing);
    EXPECT_EQ(job.Status(), state);
  }
  job.MutableJobToCtld()->mutable_array_spec()->set_end(3);
  EXPECT_EQ(job.QueryState(deadline), crane::grpc::Pending);
}

void ExpectFields(const google::protobuf::Descriptor* descriptor,
                  std::initializer_list<const char*> classified) {
  std::set<std::string> actual;
  for (int i = 0; i < descriptor->field_count(); ++i)
    actual.emplace(descriptor->field(i)->name());
  EXPECT_EQ(actual,
            (std::set<std::string>(classified.begin(), classified.end())))
      << descriptor->full_name()
      << ": classify new fields before exposing them";
}

TEST(JobQuery, QuerySchemaRequiresExplicitFieldClassification) {
  ExpectFields(JobInfo::descriptor(), {"type",
                                       "job_id",
                                       "name",
                                       "partition",
                                       "uid",
                                       "gid",
                                       "time_limit",
                                       "start_time",
                                       "end_time",
                                       "submit_time",
                                       "account",
                                       "node_num",
                                       "cmd_line",
                                       "cwd",
                                       "username",
                                       "qos",
                                       "req_total_res_view",
                                       "requested_licenses",
                                       "req_nodes",
                                       "exclude_nodes",
                                       "extra_attr",
                                       "reservation",
                                       "pod_meta",
                                       "step_info_list",
                                       "dependency_status",
                                       "held",
                                       "status",
                                       "exit_code",
                                       "priority",
                                       "pending_reason",
                                       "craned_list",
                                       "elapsed_time",
                                       "execution_node",
                                       "exclusive",
                                       "allocated_res_view",
                                       "wckey",
                                       "env",
                                       "submit_hostname",
                                       "ntasks",
                                       "deadline_time",
                                       "requeue_count",
                                       "requeue_if_failed",
                                       "array_spec",
                                       "array_task",
                                       "io_meta",
                                       "memory_per_cpu",
                                       "gres_per_node",
                                       "scheduled_nodes",
                                       "licenses_count",
                                       "requeue_eligible",
                                       "script_path",
                                       "cpus_per_task",
                                       "max_step_wait_status",
                                       "submitted_size",
                                       "query_visibility"});
  ExpectFields(crane::grpc::StepInfo::descriptor(), {"type",
                                                     "step_type",
                                                     "job_id",
                                                     "step_id",
                                                     "name",
                                                     "uid",
                                                     "gid",
                                                     "time_limit",
                                                     "start_time",
                                                     "end_time",
                                                     "submit_time",
                                                     "node_num",
                                                     "cmd_line",
                                                     "cwd",
                                                     "ntasks",
                                                     "req_total_res_view",
                                                     "req_nodes",
                                                     "exclude_nodes",
                                                     "extra_attr",
                                                     "container_meta",
                                                     "held",
                                                     "status",
                                                     "exit_code",
                                                     "craned_list",
                                                     "elapsed_time",
                                                     "execution_node",
                                                     "allocated_res_view",
                                                     "deadline_time",
                                                     "io_meta",
                                                     "cpus_per_task",
                                                     "gres_per_node",
                                                     "query_visibility"});
  ExpectFields(crane::grpc::ResourceView::descriptor(),
               {"cpu_count", "memory_bytes", "memory_sw_bytes", "gres_map"});
  ExpectFields(crane::grpc::SubmittedJobSize::descriptor(),
               {"max_nodes", "tasks", "tasks_per_node"});
  ExpectFields(crane::grpc::LicenseRequest::descriptor(),
               {"entries", "any_of"});
  ExpectFields(crane::grpc::JobToCtld::License::descriptor(), {"key", "count"});
  ExpectFields(crane::grpc::GresMap::descriptor(), {"name_gres_map"});
  ExpectFields(crane::grpc::GresCount::descriptor(), {"total", "specified"});
  ExpectFields(crane::grpc::ArraySpec::descriptor(),
               {"start", "end", "stride", "max_concurrent"});
  ExpectFields(crane::grpc::ArrayTaskIdentity::descriptor(),
               {"array_job_id", "task_id"});
  ExpectFields(
      crane::grpc::DependencyStatus::descriptor(),
      {"pending", "is_or", "ready_time", "infinite_future", "infinite_past"});
  ExpectFields(crane::grpc::DependencyCondition::descriptor(),
               {"job_id", "type", "delay_seconds"});
}
}  // namespace

namespace {
class NodeQueryTest : public ::testing::Test {
 protected:
  void SetUp() override {
    original_config_ = std::move(g_config);
    g_config = Ctld::Config{};
    auto node = std::make_shared<Ctld::Config::Node>();
    node->cpu = 4;
    node->memory_bytes = 8192;
    node->node_topo_info.sockets = 2;
    g_config.Nodes.emplace("n1", node);
    g_config.NodeOrder = {"n1"};
    g_config.CranedIdByAlias.emplace("n1", "n1");
    g_config.Partitions["batch"].nodes.emplace("n1");
    g_config.PartitionOrder = {"batch"};
    nodes_.InitFromConfig(g_config);
    nodes_.CranedUp("n1", {});
  }
  void TearDown() override { g_config = std::move(original_config_); }
  crane::grpc::CranedInfo ReadNode() {
    return nodes_.QueryCranedInfo("n1").craned_info_list(0);
  }
  Ctld::Config original_config_;
  Ctld::CranedMetaContainer nodes_;
};

TEST_F(NodeQueryTest, NativeOutageRetainsEventWithoutFormattingReason) {
  crane::grpc::ModifyCranedStateRequest request;
  request.add_craned_ids("n1");
  request.set_uid(1000);
  request.set_new_state(crane::grpc::CRANE_DRAIN);
  request.set_reason("maintenance");
  nodes_.ChangeNodeState(request);
  nodes_.CranedDown("n1");
  auto down = ReadNode();
  EXPECT_EQ(down.state_reason(), "maintenance");
  EXPECT_EQ(down.state_reason_uid(), 1000);
  ASSERT_TRUE(down.has_outage());
  EXPECT_EQ(down.outage().uid(), getuid());
  EXPECT_FALSE(down.responding());
  EXPECT_TRUE(down.has_registered());
  nodes_.CranedUp("n1", {});
  EXPECT_TRUE(ReadNode().responding());
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      down.outage(), ReadNode().outage()));
  // Updating the reason while still drained acknowledges the previous outage.
  request.set_reason("new maintenance");
  nodes_.ChangeNodeState(request);
  EXPECT_FALSE(ReadNode().has_outage());
  nodes_.CranedDown("n1");
  nodes_.CranedUp("n1", {});
  ASSERT_TRUE(ReadNode().has_outage());
  request.set_new_state(crane::grpc::CRANE_NONE);
  nodes_.ChangeNodeState(request);
  EXPECT_FALSE(ReadNode().has_outage());
  EXPECT_TRUE(ReadNode().state_reason().empty());
  EXPECT_FALSE(ReadNode().has_state_reason_uid());
  nodes_.CranedDown("n1");
  ASSERT_TRUE(ReadNode().has_outage());
  nodes_.CranedUp("n1", {});
  EXPECT_FALSE(ReadNode().has_outage());
}

TEST_F(NodeQueryTest, ExpectedPowerDisconnectHasNoOutageEvent) {
  {
    auto meta = nodes_.GetCranedMetaPtr("n1");
    meta->power_state = crane::grpc::CRANE_POWER_POWERING_OFF;
  }
  nodes_.CranedDown("n1");
  EXPECT_FALSE(ReadNode().has_outage());
}

TEST_F(NodeQueryTest, NumaRegistrationReplacesSharedSnapshot) {
  crane::grpc::CranedRemoteMeta remote;
  auto* domain = remote.mutable_node_topo_info()->add_numa_nodes();
  domain->set_numa_id(2);
  domain->add_cpu_ids(0);
  domain->add_cpu_ids(1);
  nodes_.CranedDown("n1");
  auto first = nodes_.CranedUp("n1", remote);
  ASSERT_NE(first, nullptr);
  EXPECT_EQ(first->at(0), 2);
  AffinityManager affinity(first, {0, 1});
  EXPECT_EQ(nodes_.GetCranedMetaPtr("n1")->cpu_numa_map, first);

  domain->set_numa_id(7);
  EXPECT_EQ(nodes_.CranedUp("n1", remote), first);
  nodes_.CranedDown("n1");
  auto second = nodes_.CranedUp("n1", remote);
  ASSERT_NE(second, nullptr);
  EXPECT_NE(first, second);
  EXPECT_EQ(second->at(0), 7);
  EXPECT_EQ(nodes_.GetCranedMetaPtr("n1")->cpu_numa_map, second);
  EXPECT_EQ(affinity.GetCpuNumaMap(), first);
  EXPECT_EQ(first->at(0), 2);

  nodes_.CranedDown("n1");
  EXPECT_EQ(nodes_.CranedUp("n1", {}), nullptr);
  EXPECT_EQ(nodes_.GetCranedMetaPtr("n1")->cpu_numa_map, nullptr);
  EXPECT_EQ(affinity.SelectCpus(2), (std::set<uint32_t>{0, 1}));
}

TEST_F(NodeQueryTest, SnapshotPreservesExactCleanupAndNativeHoldings) {
  ResourceInNodeV3 held, cleanup;
  held.GetCpuSet().cpu_count = cpu_t::from_raw_value(66);
  held.SetMemoryBytes(5000);
  cleanup.GetCpuSet().cpu_count = cpu_t::from_raw_value(1);
  cleanup.SetMemoryBytes(4000);
  {
    auto meta = nodes_.GetCranedMetaPtr("n1");
    meta->res_in_use = held;
    meta->rn_job_res_map.emplace(2, cleanup);
    meta->remote_meta.cpu_load = 731;
    meta->static_meta.node_topo_info.sockets = 8;
  }
  Ctld::AllocationCleanupMap ending{{2, {"n1"}}};
  crane::grpc::QueryClusterInfoRequest request;
  request.set_include_nodes(true);
  request.set_include_allocation_cleanup(true);
  const auto reply = nodes_.QueryClusterInfo(request, ending);
  ASSERT_EQ(reply.nodes_size(), 1);
  EXPECT_TRUE(reply.has_observed_at());
  const auto& node = reply.nodes(0);
  EXPECT_TRUE(node.cleanup_pending());
  EXPECT_DOUBLE_EQ(node.cleanup_resources().cpu_count(), 1.0 / 256);
  EXPECT_EQ(node.cleanup_resources().memory_bytes(), 4000);
  EXPECT_DOUBLE_EQ(node.res_alloc().cpu_count(), 66.0 / 256);
  EXPECT_EQ(node.res_alloc().memory_bytes(), 5000);
  EXPECT_EQ(node.configured_sockets(), 2);
  EXPECT_EQ(node.node_topo_info().sockets(), 8);
  ending.at(2).clear();
  auto finished = nodes_.QueryClusterInfo(request, ending).nodes(0);
  EXPECT_FALSE(finished.cleanup_pending());
  EXPECT_EQ(finished.cleanup_resources().memory_bytes(), 4000);
  nodes_.CranedDown("n1");
  // The native query keeps the observed sample; clients decide how to display
  // it.
  EXPECT_EQ(ReadNode().cpu_load(), 731);
}

TEST_F(NodeQueryTest, ClusterQueryScopesPreserveOrderMembershipAndTotals) {
  g_config.Nodes.emplace(
      "n2", std::make_shared<Ctld::Config::Node>(*g_config.Nodes.at("n1")));
  g_config.NodeOrder = {"n2", "n1"};
  g_config.BuildNodeOrderRanks();
  g_config.CranedIdByAlias.emplace("alias2", "n2");
  g_config.Partitions["batch"].nodes.emplace("n2");
  g_config.Partitions["batch"].nodelist_str = "n[1-2]";
  g_config.Partitions["shared"].nodes = {"n1", "n2"};
  g_config.Partitions["empty"] = {};
  g_config.PartitionOrder = {"shared", "batch", "empty"};
  g_config.DefaultPartition = "batch";
  g_config.Partitions["batch"].priority = 7;
  Ctld::CranedMetaContainer nodes;
  nodes.InitFromConfig(g_config);
  nodes.CranedUp("n1", {});
  nodes.CranedUp("n2", {});
  crane::grpc::QueryClusterInfoRequest request;
  request.set_include_nodes(true);
  request.set_include_partitions(true);
  auto reply = nodes.QueryClusterInfo(request);
  ASSERT_EQ(reply.nodes_size(), 2);
  EXPECT_EQ(reply.nodes(0).hostname(), "n2");
  EXPECT_EQ(reply.nodes(1).hostname(), "n1");
  EXPECT_EQ(reply.nodes(0).partition_names_size(), 2);
  EXPECT_FALSE(reply.nodes(0).has_cleanup_resources());
  ASSERT_EQ(reply.partitions_size(), 3);
  EXPECT_EQ(reply.partitions(0).name(), "shared");
  EXPECT_EQ(reply.partitions(1).name(), "batch");
  EXPECT_TRUE(reply.partitions(1).is_default());
  EXPECT_EQ(reply.partitions(1).priority(), 7);
  EXPECT_EQ(reply.partitions(2).total_nodes(), 0);

  request.add_filter_nodes("alias2");
  request.add_filter_partitions("batch");
  reply = nodes.QueryClusterInfo(request);
  ASSERT_EQ(reply.nodes_size(), 1);
  EXPECT_EQ(reply.nodes(0).hostname(), "n2");
  EXPECT_EQ(reply.nodes(0).partition_names_size(), 2);
  ASSERT_EQ(reply.partitions_size(), 1);
  EXPECT_EQ(reply.partitions(0).total_nodes(), 2);
  EXPECT_EQ(reply.partitions(0).hostlist(), "n[1-2]");

  request.clear_filter_nodes();
  request.add_filter_nodes("missing");
  reply = nodes.QueryClusterInfo(request);
  EXPECT_TRUE(reply.nodes().empty());
  ASSERT_EQ(reply.partitions_size(), 1);
  EXPECT_EQ(reply.partitions(0).total_nodes(), 2);
  request.clear_filter_partitions();
  request.add_filter_partitions("missing");
  request.clear_filter_nodes();
  reply = nodes.QueryClusterInfo(request);
  EXPECT_TRUE(reply.nodes().empty());
  EXPECT_TRUE(reply.partitions().empty());
}

TEST_F(NodeQueryTest, ClusterQueryIncludesOnlyRequestedDomains) {
  Ctld::ResvMeta reservation;
  reservation.name = "test";
  reservation.start_time = absl::FromUnixSeconds(100);
  reservation.end_time = absl::FromUnixSeconds(200);
  {
    auto reservations = nodes_.GetResvMetaMapExclusivePtr();
    reservations->emplace(reservation.name, std::move(reservation));
  }
  crane::grpc::QueryClusterInfoRequest request;
  request.set_include_nodes(true);
  auto reply = nodes_.QueryClusterInfo(request);
  EXPECT_EQ(reply.nodes_size(), 1);
  EXPECT_TRUE(reply.partitions().empty());
  EXPECT_TRUE(reply.reservations().empty());
  request.set_include_nodes(false);
  request.set_include_reservations(true);
  reply = nodes_.QueryClusterInfo(request);
  EXPECT_TRUE(reply.nodes().empty());
  EXPECT_TRUE(reply.partitions().empty());
  EXPECT_EQ(reply.reservations_size(), 1);
  EXPECT_TRUE(reply.ok());
}

TEST_F(NodeQueryTest, AllAndSingleReservationQueriesExposeActualAllocation) {
  Ctld::ResvMeta reservation;
  reservation.name = "test";
  reservation.part_id = "batch";
  reservation.creation_order = 19;
  reservation.start_time = absl::FromUnixSeconds(100);
  reservation.end_time = absl::FromUnixSeconds(200);
  reservation.craned_ids = {"n1", "n2", "n3"};
  ResourceInNodeV3 capacity;
  capacity.GetCpuSet().cpu_count = cpu_t{4};
  reservation.res_total.AddResourceInNode("n2", capacity);
  reservation.res_avail = reservation.res_total;
  reservation.accounts = {"account"};
  reservation.users_black_list = true;
  reservation.users = {"excluded"};
  {
    auto reservations = nodes_.GetResvMetaMapExclusivePtr();
    reservations->emplace(reservation.name, std::move(reservation));
  }
  const auto all = nodes_.QueryAllResvInfo();
  const auto one = nodes_.QueryResvInfo("test");
  ASSERT_EQ(all.reservation_info_list_size(), 1);
  ASSERT_EQ(one.reservation_info_list_size(), 1);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(all, one));
  const auto& info = one.reservation_info_list(0);
  EXPECT_EQ(info.creation_order(), 19);
  EXPECT_EQ(info.craned_regex(), "n2");
  ASSERT_EQ(info.allocated_nodes_size(), 1);
  EXPECT_EQ(info.allocated_nodes(0), "n2");
  EXPECT_EQ(info.res_total().cpu_count(), 4);
  EXPECT_EQ(info.res_avail().cpu_count(), 4);
  EXPECT_EQ(info.res_alloc().cpu_count(), 0);
  EXPECT_EQ(info.allowed_accounts(0), "account");
  EXPECT_EQ(info.denied_users(0), "excluded");
  EXPECT_EQ(nodes_.QueryResvInfo("absent").reservation_info_list_size(), 0);
}

class CranedIdOrderTest : public ::testing::Test {
 protected:
  void SetUp() override {
    original_config_ = std::move(g_config);
    g_config = Ctld::Config{};
    for (const auto& id : {"n1", "n2", "n3", "n4"})
      g_config.Nodes.emplace(id, std::make_shared<Ctld::Config::Node>());
  }

  void TearDown() override { g_config = std::move(original_config_); }

  Ctld::Config original_config_;
};

TEST_F(CranedIdOrderTest, UsesConfiguredOrderForSubsetsAndUnknownIds) {
  g_config.NodeOrder = {"n2", "n1", "n3", "n4"};
  g_config.BuildNodeOrderRanks();

  std::list<CranedId> ids{"z-unknown", "n4", "n1", "a-unknown", "n2"};
  Ctld::OrderCranedIdListByNodeOrder(&ids);

  EXPECT_EQ(ids,
            (std::list<CranedId>{"n2", "n1", "n4", "a-unknown", "z-unknown"}));
}

TEST_F(CranedIdOrderTest, RebuildingRanksUsesOnlyTheNewOrder) {
  g_config.NodeOrder = {"n3", "n1", "n2"};
  g_config.BuildNodeOrderRanks();
  std::list<CranedId> ids{"n2", "n1", "n3"};
  Ctld::OrderCranedIdListByNodeOrder(&ids);
  EXPECT_EQ(ids, (std::list<CranedId>{"n3", "n1", "n2"}));

  // Configuration entries may replace a node without changing its position.
  g_config.Nodes.at("n2") = std::make_shared<Ctld::Config::Node>();
  g_config.NodeOrder = {"n2", "n3", "n1"};
  g_config.BuildNodeOrderRanks();
  Ctld::OrderCranedIdListByNodeOrder(&ids);
  EXPECT_EQ(ids, (std::list<CranedId>{"n2", "n3", "n1"}));

  g_config.NodeOrder = {"n2"};
  g_config.BuildNodeOrderRanks();
  Ctld::OrderCranedIdListByNodeOrder(&ids);
  EXPECT_EQ(ids, (std::list<CranedId>{"n2", "n1", "n3"}));

  g_config.NodeOrder.clear();
  g_config.BuildNodeOrderRanks();
  Ctld::OrderCranedIdListByNodeOrder(&ids);
  EXPECT_EQ(ids, (std::list<CranedId>{"n1", "n2", "n3"}));
}

}  // namespace

namespace Ctld {

class CforedStreamTest : public ::testing::Test {
 protected:
  void SetUp() override {
    g_config.PriorityConfig.Type = Ctld::Config::Priority::Basic;
    g_job_scheduler = std::make_unique<Ctld::JobScheduler>();
    char path[] = "/tmp/crane-cfored-stream-XXXXXX";
    ASSERT_NE(::mkdtemp(path), nullptr);
    db_dir_ = path;
    g_embedded_db_client = std::make_unique<FaultStore>();
    ASSERT_TRUE(g_embedded_db_client->Init((db_dir_ / "jobs").string()));
    g_runtime_status.srv_ready.store(true);
    // Drive SubmitStepAsync synchronously from the test fixture. The
    // production submit-step loop is not started in this unit test.
    step_submit_loop_ = uvw::loop::create();
    g_job_scheduler->m_submit_step_async_handle_ =
        step_submit_loop_->resource<uvw::async_handle>();
    g_job_scheduler->m_submit_step_async_handle_->on<uvw::async_event>(
        [this](const uvw::async_event&, uvw::async_handle&) {
          g_job_scheduler->CleanStepSubmitQueueCb_();
        });
    step_submit_stop_ = step_submit_loop_->resource<uvw::async_handle>();
    step_submit_stop_->on<uvw::async_event>(
        [](const uvw::async_event&, uvw::async_handle& handle) {
          handle.parent().walk([](auto&& h) { h.close(); });
          handle.parent().stop();
        });
    step_submit_thread_ =
        std::thread([loop = step_submit_loop_] { loop->run(); });
    service_ = std::make_unique<Ctld::CtldForInternalServiceImpl>(&controller_);
    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(),
                             &port);
    builder.RegisterService(service_.get());
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);
    stub_ = crane::grpc::CraneCtldForInternal::NewStub(grpc::CreateChannel(
        fmt::format("127.0.0.1:{}", port), grpc::InsecureChannelCredentials()));
  }

  void TearDown() override {
    if (server_) {
      server_->Shutdown();
      server_->Wait();
    }
    g_runtime_status.srv_ready.store(false);
    if (step_submit_stop_) step_submit_stop_->send();
    if (step_submit_thread_.joinable()) step_submit_thread_.join();
    step_submit_stop_.reset();
    step_submit_loop_.reset();
    g_job_scheduler.reset();
    g_embedded_db_client.reset();
    std::filesystem::remove_all(db_dir_);
  }

  void InstallJob(std::unique_ptr<JobInCtld> job) {
    g_job_scheduler->m_running_job_map_.emplace(job->JobId(), std::move(job));
  }

  void InstallPendingJob(std::unique_ptr<JobInCtld> job) {
    g_job_scheduler->m_pending_job_map_.emplace(job->JobId(), std::move(job));
  }

  void InstallStepHostJob(job_id_t job_id) {
    auto job = std::make_unique<JobInCtld>();
    job->SetJobId(job_id);
    job->uid = ::getuid();
    job->type = crane::grpc::Interactive;
    job->node_num = 1;
    job->ntasks = 1;
    job->SetStatus(crane::grpc::Running);
    job->SetStartTime(absl::Now());
    ResourceInNodeV3 node;
    node.GetCpuSet().cpu_count = cpu_t{4};
    node.SetMemoryBytes(4096);
    node.SetMemorySwBytes(4096);
    ResourceV3 allocation;
    allocation.AddResourceInNode("node", node);
    job->SetReqTotalResView(allocation.View());
    job->SetStepResAvail(allocation);
    job->SetAllocatedRes(ResourceV3(allocation));
    job->SetCranedIds({"node"});
    InstallJob(std::move(job));
  }

  crane::grpc::StepToCtld MakeStepProto(job_id_t job_id,
                                        const std::string& cfored_name) {
    crane::grpc::StepToCtld step;
    step.set_job_id(job_id);
    step.set_type(crane::grpc::Interactive);
    step.set_uid(::getuid());
    step.add_gids(::getgid());
    step.set_name("common");
    step.set_node_num(1);
    step.set_ntasks_per_node(1);
    step.set_ntasks(1);
    step.mutable_time_limit()->set_seconds(3600);
    step.set_mem_per_cpu(1024);
    step.set_cpus_per_task(1);
    step.mutable_interactive_meta()->set_cfored_name(cfored_name);
    step.mutable_interactive_meta()->set_interactive_type(
        crane::grpc::Crun);
    return step;
  }

  CommonStepInCtld* FindRunningStep(job_id_t job_id, step_id_t step_id) {
    auto& scheduler = *g_job_scheduler;
    absl::MutexLock guard(&scheduler.m_running_job_map_mtx_);
    auto it = scheduler.m_running_job_map_.find(job_id);
    if (it == scheduler.m_running_job_map_.end()) return nullptr;
    return it->second->GetStep(step_id);
  }

  using CforedTestStream =
      grpc::ClientReaderWriter<crane::grpc::StreamCforedRequest,
                               crane::grpc::StreamCtldReply>;

  std::unique_ptr<CforedTestStream> OpenCforedStream(
      grpc::ClientContext* context, const std::string& owner) {
    context->set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
    auto stream = stub_->CforedStream(context);
    crane::grpc::StreamCforedRequest registration;
    registration.set_type(
        crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
    auto* reg = registration.mutable_payload_cfored_reg();
    reg->set_cfored_name(owner);
    reg->set_step_accept_ack_protocol(true);
    EXPECT_TRUE(stream->Write(registration));
    crane::grpc::StreamCtldReply reply;
    EXPECT_TRUE(stream->Read(&reply));
    EXPECT_EQ(reply.type(),
              crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
    EXPECT_TRUE(reply.payload_cfored_reg_ack().ok());
    EXPECT_TRUE(reply.payload_cfored_reg_ack().pending_step_recovery());
    EXPECT_TRUE(
        reply.payload_cfored_reg_ack().step_accept_ack_protocol());
    return stream;
  }

  void BarrierAndClose(grpc::ClientContext* context,
                       CforedTestStream* stream) {
    crane::grpc::StreamCforedRequest barrier;
    barrier.set_type(crane::grpc::StreamCforedRequest::STEP_META_REQUEST);
    barrier.mutable_payload_step_meta_req()->set_job_id(999);
    EXPECT_TRUE(stream->Write(barrier));
    crane::grpc::StreamCtldReply reply;
    EXPECT_TRUE(stream->Read(&reply));
    EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::STEP_META_REPLY);
    context->TryCancel();
    stream->Finish();
  }

  void RestoreSteps(JobInCtld& job) {
    g_job_scheduler->RestoreStepServices_(job, controller_);
  }

  std::unique_ptr<CommonStepInCtld> DequeueSinglePendingStepCancel() {
    JobScheduler::CancelJobQueueElem queued{
        JobScheduler::CancelRunningJobQueueElem{}};
    if (!g_job_scheduler->m_cancel_job_queue_.try_dequeue(queued))
      return nullptr;
    auto* pending_cancel =
        std::get_if<JobScheduler::CancelPendingStepQueueElem>(&queued);
    EXPECT_NE(pending_cancel, nullptr);
    JobScheduler::CancelJobQueueElem extra{
        JobScheduler::CancelRunningJobQueueElem{}};
    EXPECT_FALSE(g_job_scheduler->m_cancel_job_queue_.try_dequeue(extra));
    return pending_cancel ? std::move(pending_cancel->step) : nullptr;
  }

  void InvalidateWriter() {
    controller_.GetStreamProxy("login")->WithWriter(
        [](CforedStreamWriter& writer) { writer.Invalidate(); });
  }

  class FaultStore : public RocksDbEmbeddedStore {
   public:
    bool fail_write{false};
    std::function<void()> before_store;
    std::function<void(const crane::grpc::RuntimeAttrOfJob&)> before_job_store;
    bool UpdateRuntimeAttrOfStep(
        txn_id_t txn, db_id_t id,
        const crane::grpc::RuntimeAttrOfStep& attr) override {
      if (auto hook = std::exchange(before_store, {})) hook();
      return RocksDbEmbeddedStore::UpdateRuntimeAttrOfStep(txn, id, attr);
    }
    DbWriteResult UpdateRuntimeAttrOfStepIfExists(
        txn_id_t txn, db_id_t id,
        const crane::grpc::RuntimeAttrOfStep& attr) override {
      if (fail_write) return DbWriteResult::kError;
      return RocksDbEmbeddedStore::UpdateRuntimeAttrOfStepIfExists(txn, id,
                                                                   attr);
    }
    bool UpdateRuntimeAttrOfJob(
        txn_id_t txn, db_id_t id,
        const crane::grpc::RuntimeAttrOfJob& attr) override {
      if (before_job_store) before_job_store(attr);
      return RocksDbEmbeddedStore::UpdateRuntimeAttrOfJob(txn, id, attr);
    }
  };

  FaultStore* InjectFault() {
    return static_cast<FaultStore*>(g_embedded_db_client.get());
  }

  CommonStepInCtld* InstallConfiguringStep() {
    auto job = std::make_unique<JobInCtld>();
    job->SetJobId(42);
    job->type = crane::grpc::Batch;
    auto step = std::make_unique<CommonStepInCtld>();
    auto* current = step.get();
    step->job = job.get();
    step->job_id = 42;
    step->SetStepType(crane::grpc::COMMON);
    step->type = crane::grpc::Interactive;
    step->SetStatus(crane::grpc::Configuring);
    step->SetExecutionNodes({"a", "b"});
    step->SetConfiguringNodes({"a", "b"});
    step->SetPendingFinalStatus(crane::grpc::Invalid);
    step->MutableStepToCtld()->set_job_id(42);
    step->MutableStepToCtld()->set_type(crane::grpc::Interactive);
    step->MutableStepToCtld()->mutable_interactive_meta()->set_cfored_name(
        "login");
    step->MutableStepToCtld()->mutable_interactive_meta()->set_interactive_type(
        crane::grpc::Crun);
    EXPECT_TRUE(g_embedded_db_client->AppendSteps({step.get()}));
    step->SetStepId(2);
    EXPECT_EQ(g_embedded_db_client->UpdateRuntimeAttrOfStepIfExists(
                  0, step->StepDbId(), step->RuntimeAttr()),
              DbWriteResult::kStored);
    controller_.RestoreInteractiveStep(step.get());
    job->AddStep(std::move(step));
    InstallJob(std::move(job));
    return current;
  }

  void CancelRunningStep(CommonStepInCtld* step, bool failure_first = false) {
    step->SetStatus(crane::grpc::Running);
    step->SetConfiguringNodes({});
    step->SetRunningNodes({"a", "b"});
    auto loop = uvw::loop::create();
    auto& scheduler = *g_job_scheduler;
    auto handle = loop->resource<uvw::async_handle>();
    scheduler.m_cancel_job_async_handle_ = handle;
    scheduler.m_job_status_change_async_handle_ = handle;
    if (failure_first)
      scheduler.StepStatusChangeAsync(42, 2, "b", crane::grpc::Completing, 1,
                                      "rank exited before Finalize", {},
                                      crane::grpc::Failed, true);
    EXPECT_EQ(scheduler.TerminateRunningStep({{42, {2}}}),
              CraneErrCode::SUCCESS);
    handle->close();
    loop->run();
    scheduler.m_cancel_job_async_handle_.reset();
    scheduler.m_job_status_change_async_handle_.reset();
    // Apply the real queue in FIFO order without dispatching RPCs to fake
    // nodes.
    StepStatusChangeContext ctx;
    decltype(scheduler.m_job_status_change_incoming_) incoming;
    {
      absl::MutexLock lock(&scheduler.m_job_status_change_queue_mtx_);
      incoming.swap(scheduler.m_job_status_change_incoming_);
      scheduler.m_job_status_change_queue_size_ = 0;
    }
    ASSERT_EQ(incoming.size(), failure_first ? 2U : 1U);
    for (const auto& report : incoming) {
      EXPECT_EQ(report.job_id, step->job_id);
      EXPECT_EQ(report.step_id, step->StepId());
      EXPECT_FALSE(report.ApplyTo(*step, ctx));
    }
    if (failure_first)
      EXPECT_TRUE(ctx.craned_mpi_failure_steps.at("a").at(42).contains(2));
  }

  void PersistPartialStatus() {
    auto& scheduler = *g_job_scheduler;
    scheduler.m_job_status_change_pending_.push_back(
        {.job_id = 42,
         .step_id = 2,
         .exit_code = 0,
         .new_status = crane::grpc::Completing,
         .craned_index = "a"});
    scheduler.m_job_status_change_queue_size_ = 1;
    scheduler.CleanJobStatusChangeQueueCb_();
  }

  bool JobMapsAvailable() {
    auto& scheduler = *g_job_scheduler;
    if (!scheduler.m_pending_job_map_mtx_.TryLock()) return false;
    scheduler.m_pending_job_map_mtx_.Unlock();
    if (!scheduler.m_running_job_map_mtx_.TryLock()) return false;
    scheduler.m_running_job_map_mtx_.Unlock();
    return true;
  }

  void TrackRunningNodeJob(const std::string& node_name, job_id_t job_id) {
    g_job_scheduler->m_node_to_jobs_map_[node_name].insert(job_id);
  }

  void PushStatusChange(job_id_t job_id, step_id_t step_id, uint32_t exit_code,
                        crane::grpc::JobStatus new_status,
                        const std::string& craned_index,
                        const std::string& reason,
                        const google::protobuf::Timestamp& timestamp,
                        bool node_launch_fault = false,
                        std::string node_drain_reason = {}) {
    auto& scheduler = *g_job_scheduler;
    scheduler.m_job_status_change_pending_.push_back(
        {.job_id = job_id,
         .step_id = step_id,
         .exit_code = exit_code,
         .new_status = new_status,
         .craned_index = craned_index,
         .reason = reason,
         .timestamp = timestamp,
         .node_launch_fault = node_launch_fault,
         .node_drain_reason = std::move(node_drain_reason)});
    ++scheduler.m_job_status_change_queue_size_;
  }

  void ReportAllocStepsRejected(const CranedId& craned_id,
                                const crane::grpc::AllocStepsReply& reply,
                                uint32_t default_exit_code,
                                const char* default_reason,
                                const google::protobuf::Timestamp& timestamp) {
    g_job_scheduler->ReportAllocStepsRejected_(
        craned_id, reply, default_exit_code, default_reason, timestamp);
  }

  Ctld::JobInCtld* FindPendingJob(job_id_t job_id) {
    auto& scheduler = *g_job_scheduler;
    absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
    auto it = scheduler.m_pending_job_map_.find(job_id);
    return it == scheduler.m_pending_job_map_.end() ? nullptr
                                                    : it->second.get();
  }

  Ctld::JobInCtld* FindRunningJob(job_id_t job_id) {
    auto& scheduler = *g_job_scheduler;
    absl::MutexLock guard(&scheduler.m_running_job_map_mtx_);
    auto it = scheduler.m_running_job_map_.find(job_id);
    return it == scheduler.m_running_job_map_.end() ? nullptr
                                                    : it->second.get();
  }

  void FlushStatusChanges() { g_job_scheduler->CleanJobStatusChangeQueueCb_(); }

  void WaitRpcPool() { g_job_scheduler->m_rpc_worker_pool_->wait(); }

  Ctld::CtldServer controller_;
  std::filesystem::path db_dir_;
  std::shared_ptr<uvw::loop> step_submit_loop_;
  std::shared_ptr<uvw::async_handle> step_submit_stop_;
  std::thread step_submit_thread_;
  std::unique_ptr<Ctld::CtldForInternalServiceImpl> service_;
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<crane::grpc::CraneCtldForInternal::Stub> stub_;
};

TEST_F(CforedStreamTest, MpiCancelPrecedesRemoteFenceFailure) {
  auto* step = InstallConfiguringStep();
  step->MutableStepToCtld()->mutable_interactive_meta()->set_mpi("pmi2");
  CancelRunningStep(step);
  StepStatusChangeContext ctx;
  step->StepStatusChange(crane::grpc::Completing, ExitCode::EC_MPI_ERR,
                         "parent cancelled Fence", "b", {}, &ctx,
                         crane::grpc::Failed);
  EXPECT_TRUE(ctx.craned_mpi_failure_steps.empty());
  EXPECT_EQ(step->PendingFinalStatus(), crane::grpc::Cancelled);
  constexpr auto code = ExitCode::kTerminationSignalBase + SIGTERM;
  step->StepStatusChange(crane::grpc::Completing, code, "", "a", {}, &ctx,
                         crane::grpc::Cancelled);
  EXPECT_EQ(step->PendingFinalStatus(), crane::grpc::Cancelled);
  EXPECT_EQ(step->PendingFinalExitCode(), code);
}

TEST_F(CforedStreamTest, MpiCancelDistinguishesUnlaunchedNodeFromCleanExit) {
  auto* step = InstallConfiguringStep();
  step->MutableStepToCtld()->mutable_interactive_meta()->set_mpi("pmix");
  CancelRunningStep(step);
  StepStatusChangeContext ctx;
  step->StepStatusChange(crane::grpc::Completing, ExitCode::EC_TERMINATED,
                         "before launch", "a", {}, &ctx,
                         crane::grpc::Cancelled);
  EXPECT_EQ(step->PendingFinalExitCode(), ExitCode::EC_TERMINATED);
  step->StepStatusChange(crane::grpc::Completing, 0, "", "b", {}, &ctx,
                         crane::grpc::Cancelled);
  EXPECT_EQ(step->PendingFinalStatus(), crane::grpc::Cancelled);
  EXPECT_EQ(step->PendingFinalExitCode(), 0);
}

TEST_F(CforedStreamTest, MpiCancelPreservesEarlierFailure) {
  auto* step = InstallConfiguringStep();
  step->MutableStepToCtld()->mutable_interactive_meta()->set_mpi("pmi2");
  CancelRunningStep(step, true);
  StepStatusChangeContext ctx;
  step->StepStatusChange(crane::grpc::Completing, 0, "", "a", {}, &ctx,
                         crane::grpc::Cancelled);
  EXPECT_EQ(step->PendingFinalStatus(), crane::grpc::Failed);
  EXPECT_EQ(step->PendingFinalExitCode(), 1U);
}

TEST_F(CforedStreamTest, RestoresRendezvousBeforeMpiStepLaunch) {
  JobInCtld job;
  job.SetJobId(42);
  job.type = crane::grpc::Batch;
  for (const auto& [id, protocol] :
       {std::pair{2, "pmi2"}, std::pair{3, "pmix"}}) {
    crane::grpc::StepInEmbeddedDb record;
    auto* spec = record.mutable_step_to_ctld();
    spec->set_job_id(42);
    spec->set_type(crane::grpc::Interactive);
    spec->mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
    spec->mutable_interactive_meta()->set_mpi(protocol);
    spec->mutable_interactive_meta()->set_cfored_name("login");
    auto* attr = record.mutable_runtime_attr();
    attr->set_step_id(id);
    attr->set_step_type(crane::grpc::COMMON);
    attr->set_status(crane::grpc::Configuring);
    attr->set_pending_final_status(crane::grpc::Invalid);
    attr->add_craned_ids("a");
    attr->add_craned_ids("b");
    auto step = std::make_unique<CommonStepInCtld>();
    step->RecoverFromDb(job, record);
    job.AddStep(std::move(step));
  }
  RestoreSteps(job);
  auto& endpoints = g_job_scheduler->GetMpiEndpointsMap();
  for (int id : {2, 3}) {
    crane::grpc::mpi::BroadcastMpiEndpointRequest report;
    report.set_job_id(42);
    report.set_step_id(id);
    report.set_protocol(id == 2 ? crane::grpc::mpi::PROTOCOL_PMI
                                : crane::grpc::mpi::PROTOCOL_PMIX);
    report.add_craned_ids("a");
    report.add_craned_ids("b");
    report.mutable_endpoint()->set_address("1234");
    ASSERT_TRUE(endpoints.modify_if({42, id}, [&](auto& entry) {
      report.mutable_endpoint()->set_craned_id("a");
      ASSERT_TRUE(entry.second.Accept(report));
      report.mutable_endpoint()->set_craned_id("b");
      auto result = entry.second.Accept(report);
      ASSERT_TRUE(result && *result);
      EXPECT_EQ((**result).endpoints_size(), 2);
    }));
  }
}

std::unique_ptr<MongodbClient> TakeSharedTestMongodbClient();
void ReturnSharedTestMongodbClient(std::unique_ptr<MongodbClient> client);

class ScopedTestMongoClient {
 public:
  ScopedTestMongoClient()
      : old_level_(std::exchange(g_config.CraneCtldDebugLevel, "off")) {
    g_db_client = TakeSharedTestMongodbClient();
  }
  ~ScopedTestMongoClient() {
    ReturnSharedTestMongodbClient(std::move(g_db_client));
    g_config.CraneCtldDebugLevel = std::move(old_level_);
  }

 private:
  std::string old_level_;
};

TEST_F(CforedStreamTest, CompletionWaitsForOlderStatusWrite) {
  auto* step = InstallConfiguringStep();
  auto* fault = InjectFault();
  ScopedTestMongoClient mongo_client;
  std::promise<void> writing, release, requested;
  auto gate = release.get_future();
  fault->before_store = [&] {
    writing.set_value();
    gate.wait();
  };
  auto status_write =
      std::async(std::launch::async, [&] { PersistPartialStatus(); });
  auto reached_write = writing.get_future().wait_for(std::chrono::seconds(5));
  EXPECT_EQ(reached_write, std::future_status::ready);
  EXPECT_TRUE(JobMapsAvailable());
  auto completion = std::async(std::launch::async, [&] {
    requested.set_value();
    return g_job_scheduler->TerminatePendingOrRunningIaStep(42, 2, "login");
  });
  requested.get_future().wait();
  EXPECT_EQ(completion.wait_for(std::chrono::milliseconds(100)),
            std::future_status::timeout);
  release.set_value();
  status_write.get();
  EXPECT_EQ(completion.get(), CraneErrCode::SUCCESS);
  auto db_id = step->StepDbId();
  g_embedded_db_client.reset();
  g_embedded_db_client = MakeEmbeddedDbClient();
  ASSERT_TRUE(g_embedded_db_client->Init((db_dir_ / "jobs").string()));
  crane::grpc::StepInEmbeddedDb stored;
  ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(0, db_id, &stored));
  EXPECT_EQ(stored.runtime_attr().pending_final_status(),
            crane::grpc::Completed);
  CommonStepInCtld recovered;
  recovered.RecoverFromDb(*step->job, stored);
  StepStatusChangeContext ready;
  recovered.StepStatusChange(crane::grpc::Starting, 0, "", "b", {}, &ready);
  EXPECT_EQ(recovered.Status(), crane::grpc::Completing);
  EXPECT_TRUE(ready.craned_step_exec_map.empty());
}

TEST_F(CforedStreamTest, Step0LaunchFailureDrainsNodeBeforeRequeue) {
  ScopedTestMongoClient mongo_client;
  const bool old_requeue = g_config.CtldConf.JobRequeue;
  const auto old_nodes = g_config.Nodes;
  const auto old_node_order = g_config.NodeOrder;
  const auto old_aliases = g_config.CranedIdByAlias;
  const auto old_partitions = g_config.Partitions;
  const auto old_partition_order = g_config.PartitionOrder;
  auto old_meta = std::move(g_meta_container);
  auto old_account = std::move(g_account_meta_container);
  auto old_keeper = std::move(g_craned_keeper);
  absl::Cleanup restore = [&] {
    WaitRpcPool();
    g_config.CtldConf.JobRequeue = old_requeue;
    g_config.Nodes = old_nodes;
    g_config.NodeOrder = old_node_order;
    g_config.CranedIdByAlias = old_aliases;
    g_config.Partitions = old_partitions;
    g_config.PartitionOrder = old_partition_order;
    g_craned_keeper = std::move(old_keeper);
    spdlog::drop("conn");
    g_runtime_status.conn_logger.reset();
    g_account_meta_container = std::move(old_account);
    g_meta_container = std::move(old_meta);
  };

  g_config.CtldConf.JobRequeue = true;
  g_config.Nodes.clear();
  g_config.NodeOrder.clear();
  g_config.CranedIdByAlias.clear();
  g_config.Partitions.clear();
  const char* const kTestNodes[] = {"node0", "node1", "node2", "node3",
                                    "node4", "node5", "node6", "node7",
                                    "node8", "stale"};
  for (const char* name : kTestNodes) {
    auto node = std::make_shared<Config::Node>();
    node->cpu = 4;
    node->memory_bytes = 4096ULL * 1024 * 1024;
    g_config.Nodes.emplace(name, std::move(node));
    g_config.NodeOrder.push_back(name);
    g_config.CranedIdByAlias.emplace(name, name);
    g_config.Partitions["CPU"].nodes.emplace(name);
  }
  g_config.PartitionOrder = {"CPU"};

  g_meta_container = std::make_unique<CranedMetaContainer>();
  g_meta_container->InitFromConfig(g_config);
  for (const char* name : kTestNodes) {
    g_meta_container->CranedUp(name, {});
  }
  g_account_meta_container = std::make_unique<AccountMetaContainer>();
  g_craned_keeper = std::make_unique<CranedKeeper>(0);

  // Pre-drain node1 to confirm existing craned-supplied drain reason is kept.
  ASSERT_TRUE(g_meta_container->UpdateNodeDrainState(
      "node1", true, "Supervisor launch failed (not ready)"));

  auto install_single_node_daemon_job =
      [&](const std::string& node_name, crane::grpc::JobType job_type,
          crane::grpc::JobStatus daemon_status) {
        auto job = std::make_unique<JobInCtld>();
        job->type = job_type;
        job->SetUsername("u1");
        job->account = "acct1";
        job->account_chain = {"acct1", "root"};
        job->qos = "normal";
        job->partition_id = "CPU";
        job->SetTimeLimit(absl::Minutes(5));
        job->SetCranedIds({node_name});
        job->SetStatus(crane::grpc::Pending);
        std::vector<JobInCtld*> batch{job.get()};
        EXPECT_TRUE(
            g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(batch));
        const job_id_t job_id = job->JobId();
        job->SetStatus(crane::grpc::Running);
        job->SetStartTime(absl::Now());
        job->SetEndTime(job->StartTime() + job->time_limit);
        EXPECT_EQ(g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
                      0, job->JobDbId(), job->RuntimeAttr()),
                  DbWriteResult::kStored);

        auto daemon = std::make_unique<DaemonStepInCtld>();
        daemon->job = job.get();
        daemon->job_id = job_id;
        daemon->SetStepId(kDaemonStepId);
        daemon->SetStepType(crane::grpc::DAEMON);
        daemon->SetExecutionNodes({node_name});
        if (daemon_status == crane::grpc::Configuring) {
          daemon->SetConfiguringNodes({node_name});
          daemon->SetRunningNodes({node_name});
        } else {
          daemon->SetRunningNodes({node_name});
        }
        daemon->SetStatus(daemon_status);
        EXPECT_TRUE(g_embedded_db_client->AppendSteps({daemon.get()}));
        job->SetDaemonStep(std::move(daemon));

        TrackRunningNodeJob(node_name, job_id);
        InstallJob(std::move(job));
        return job_id;
      };

  auto now_ts = google::protobuf::util::TimeUtil::GetCurrentTime();

  // 1. Single-node Batch Step 0 launch failure with explicit node_launch_fault
  //    must drain node0 BEFORE ResetAndRequeueJobs_ persists and re-inserts the
  //    job into m_pending_job_map_ with requeue_count == 1.
  const job_id_t job0 = install_single_node_daemon_job(
      "node0", crane::grpc::Batch, crane::grpc::Completing);
  // Pre-drained node1 keeps its original craned-supplied reason.
  const job_id_t job1 = install_single_node_daemon_job(
      "node1", crane::grpc::Batch, crane::grpc::Completing);
  // Single transient NSS failure (EC_SPAWN_FAILED, node_launch_fault=false):
  // requeues the job WITHOUT draining node2.
  const job_id_t job2 = install_single_node_daemon_job(
      "node2", crane::grpc::Batch, crane::grpc::Completing);
  // Container pod sandbox failure (EC_SPAWN_FAILED, node_launch_fault=false):
  // does NOT drain node3 and does NOT requeue.
  const job_id_t job3 = install_single_node_daemon_job(
      "node3", crane::grpc::Container, crane::grpc::Completing);
  // Disconnected node4 receives an accepted Step 0 launch fault; drain must
  // persist across CranedUp reconnect.
  const job_id_t job4 = install_single_node_daemon_job(
      "node4", crane::grpc::Batch, crane::grpc::Completing);
  g_meta_container->CranedDown("node4");

  auto* fault = InjectFault();
  bool observed_requeue_write = false;
  bool node0_drained_before_requeue_write = false;
  fault->before_job_store = [&](const crane::grpc::RuntimeAttrOfJob& attr) {
    if (attr.job_id() == job0 && attr.status() == crane::grpc::Pending &&
        attr.requeue_count() == 1) {
      observed_requeue_write = true;
      auto n0 = g_meta_container->GetCranedMetaPtr("node0");
      node0_drained_before_requeue_write = n0 && n0->drain;
    }
  };

  // Stale report from a non-execution node ("stale") against job0 must be
  // rejected without draining "stale".
  PushStatusChange(job0, kDaemonStepId, ExitCode::EC_SPAWN_FAILED,
                   crane::grpc::Failed, "stale", "stale report", now_ts,
                   /*node_launch_fault=*/true, "Stale node fault");
  PushStatusChange(
      job0, kDaemonStepId, ExitCode::EC_SPAWN_FAILED, crane::grpc::Failed,
      "node0", "Cannot spawn a new process inside the instance of job", now_ts,
      /*node_launch_fault=*/true, "Supervisor launch failed (not ready)");
  PushStatusChange(job1, kDaemonStepId, ExitCode::EC_CGROUP_ERR,
                   crane::grpc::Failed, "node1", "Failed to get cgroup for job",
                   now_ts, /*node_launch_fault=*/true,
                   "Job cgroup creation failed");
  PushStatusChange(job2, kDaemonStepId, ExitCode::EC_SPAWN_FAILED,
                   crane::grpc::Failed, "node2",
                   "user lookup NSS error: Input/output error", now_ts,
                   /*node_launch_fault=*/false);
  PushStatusChange(job3, kDaemonStepId, ExitCode::EC_SPAWN_FAILED,
                   crane::grpc::Failed, "node3",
                   "RunPodSandbox failed: UNAVAILABLE", now_ts,
                   /*node_launch_fault=*/false);
  PushStatusChange(job4, kDaemonStepId, ExitCode::EC_CGROUP_ERR,
                   crane::grpc::Failed, "node4", "Step cgroup creation failed",
                   now_ts, /*node_launch_fault=*/true,
                   "Step cgroup creation failed");
  FlushStatusChanges();
  fault->before_job_store = nullptr;

  EXPECT_TRUE(observed_requeue_write);
  EXPECT_TRUE(node0_drained_before_requeue_write);

  {
    auto node0 = g_meta_container->GetCranedMetaPtr("node0");
    ASSERT_TRUE(static_cast<bool>(node0));
    EXPECT_TRUE(node0->drain);
    EXPECT_EQ(node0->state_reason, "Supervisor launch failed (not ready)");
  }
  EXPECT_EQ(FindRunningJob(job0), nullptr);
  auto* requeued0 = FindPendingJob(job0);
  ASSERT_NE(requeued0, nullptr);
  EXPECT_EQ(requeued0->Status(), crane::grpc::Pending);
  EXPECT_EQ(requeued0->RequeueCount(), 1);

  {
    auto node1 = g_meta_container->GetCranedMetaPtr("node1");
    ASSERT_TRUE(static_cast<bool>(node1));
    EXPECT_TRUE(node1->drain);
    EXPECT_EQ(node1->state_reason, "Supervisor launch failed (not ready)");
  }
  ASSERT_NE(FindPendingJob(job1), nullptr);
  EXPECT_EQ(FindPendingJob(job1)->RequeueCount(), 1);

  // Single transient NSS failure requeues without draining node2.
  {
    auto node2 = g_meta_container->GetCranedMetaPtr("node2");
    ASSERT_TRUE(static_cast<bool>(node2));
    EXPECT_FALSE(node2->drain);
  }
  auto* requeued2 = FindPendingJob(job2);
  ASSERT_NE(requeued2, nullptr);
  EXPECT_EQ(requeued2->RequeueCount(), 1);

  // Container pod sandbox failure does not drain node3 and does not requeue.
  {
    auto node3 = g_meta_container->GetCranedMetaPtr("node3");
    ASSERT_TRUE(static_cast<bool>(node3));
    EXPECT_FALSE(node3->drain);
  }
  EXPECT_EQ(FindRunningJob(job3), nullptr);
  EXPECT_EQ(FindPendingJob(job3), nullptr);

  // Stale non-execution sender stays un-drained.
  {
    auto stale = g_meta_container->GetCranedMetaPtr("stale");
    ASSERT_TRUE(static_cast<bool>(stale));
    EXPECT_FALSE(stale->drain);
  }

  // Down node4 was drained for fault and stays drained after CranedUp.
  {
    auto node4_down = g_meta_container->GetCranedMetaPtr("node4");
    ASSERT_TRUE(static_cast<bool>(node4_down));
    EXPECT_FALSE(node4_down->alive);
    EXPECT_TRUE(node4_down->drain);
    EXPECT_EQ(node4_down->state_reason, "Step cgroup creation failed");
  }
  g_meta_container->CranedUp("node4", {});
  {
    auto node4_up = g_meta_container->GetCranedMetaPtr("node4");
    ASSERT_TRUE(static_cast<bool>(node4_up));
    EXPECT_TRUE(node4_up->alive);
    EXPECT_TRUE(node4_up->drain);
    EXPECT_EQ(node4_up->state_reason, "Step cgroup creation failed");
  }

  // 2. AllocSteps rejection boundary preserves per-step exit codes and
  //    node_launch_fault dispositions.
  const job_id_t job5 = install_single_node_daemon_job(
      "node5", crane::grpc::Batch, crane::grpc::Configuring);
  const job_id_t job6 = install_single_node_daemon_job(
      "node6", crane::grpc::Batch, crane::grpc::Configuring);
  const job_id_t job7 = install_single_node_daemon_job(
      "node7", crane::grpc::Batch, crane::grpc::Configuring);
  const job_id_t job8 = install_single_node_daemon_job(
      "node8", crane::grpc::Batch, crane::grpc::Configuring);

  auto make_alloc_reply = [](job_id_t jid, uint32_t exit_code,
                             const std::string& reason, bool node_launch_fault,
                             const std::string& drain_reason) {
    crane::grpc::AllocStepsReply reply;
    (*reply.mutable_failed_job_step_ids_map())[jid].add_steps(kDaemonStepId);
    auto* f = reply.add_step_failures();
    f->set_job_id(jid);
    f->set_step_id(kDaemonStepId);
    f->set_exit_code(exit_code);
    f->set_reason(reason);
    f->set_node_launch_fault(node_launch_fault);
    if (!drain_reason.empty()) f->set_node_drain_reason(drain_reason);
    return reply;
  };

  // Non-NSS authorization rejection -> EC_PERMISSION_DENIED: fails without
  // requeue and without draining node5.
  ReportAllocStepsRejected(
      "node5",
      make_alloc_reply(job5, ExitCode::EC_PERMISSION_DENIED,
                       "PRIMARY_GID_NOT_AUTHORIZED", false, ""),
      ExitCode::EC_RPC_ERR, "AllocStepsRejected", now_ts);
  // Single transient NSS rejection -> EC_SPAWN_FAILED, node_launch_fault=false:
  // requeues without draining node6.
  ReportAllocStepsRejected(
      "node6",
      make_alloc_reply(job6, ExitCode::EC_SPAWN_FAILED,
                       "user lookup NSS error: EIO", false, ""),
      ExitCode::EC_RPC_ERR, "AllocStepsRejected", now_ts);
  // Threshold-met NSS rejection -> EC_SPAWN_FAILED, node_launch_fault=true:
  // drains node7 and requeues job7.
  ReportAllocStepsRejected(
      "node7",
      make_alloc_reply(job7, ExitCode::EC_SPAWN_FAILED,
                       "getgrouplist failed: EIO", true,
                       "NSS lookup failed: getgrouplist failed: EIO"),
      ExitCode::EC_RPC_ERR, "AllocStepsRejected", now_ts);
  // Legacy craned reply without step_failures falls back to EC_RPC_ERR
  // (requeues without draining node8).
  crane::grpc::AllocStepsReply legacy_reply;
  (*legacy_reply.mutable_failed_job_step_ids_map())[job8].add_steps(
      kDaemonStepId);
  ReportAllocStepsRejected("node8", legacy_reply, ExitCode::EC_RPC_ERR,
                           "AllocStepsRejected", now_ts);

  FlushStatusChanges();

  EXPECT_FALSE(g_meta_container->GetCranedMetaPtr("node5")->drain);
  EXPECT_EQ(FindRunningJob(job5), nullptr);
  EXPECT_EQ(FindPendingJob(job5), nullptr);

  EXPECT_FALSE(g_meta_container->GetCranedMetaPtr("node6")->drain);
  ASSERT_NE(FindPendingJob(job6), nullptr);
  EXPECT_EQ(FindPendingJob(job6)->RequeueCount(), 1);

  {
    auto node7 = g_meta_container->GetCranedMetaPtr("node7");
    ASSERT_TRUE(static_cast<bool>(node7));
    EXPECT_TRUE(node7->drain);
    EXPECT_EQ(node7->state_reason,
              "NSS lookup failed: getgrouplist failed: EIO");
  }
  ASSERT_NE(FindPendingJob(job7), nullptr);
  EXPECT_EQ(FindPendingJob(job7)->RequeueCount(), 1);

  EXPECT_FALSE(g_meta_container->GetCranedMetaPtr("node8")->drain);
  ASSERT_NE(FindPendingJob(job8), nullptr);
  EXPECT_EQ(FindPendingJob(job8)->RequeueCount(), 1);
}

TEST_F(CforedStreamTest, CompletionRetryRequiresDurableCleanup) {
  auto* step = InstallConfiguringStep();
  auto* fault = InjectFault();
  fault->fail_write = true;
  crane::grpc::StreamCforedRequest registration, completion, barrier;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  registration.mutable_payload_cfored_reg()->set_cfored_name("login");
  registration.mutable_payload_cfored_reg()->set_step_accept_ack_protocol(true);
  completion.set_type(crane::grpc::StreamCforedRequest::JOB_COMPLETION_REQUEST);
  completion.mutable_payload_job_complete_req()->set_job_id(42);
  completion.mutable_payload_job_complete_req()->set_step_id(2);
  barrier.set_type(crane::grpc::StreamCforedRequest::STEP_META_REQUEST);
  barrier.mutable_payload_step_meta_req()->set_job_id(999);
  for (int attempt = 0; attempt < 3; ++attempt) {
    grpc::ClientContext connection;
    connection.set_deadline(std::chrono::system_clock::now() +
                            std::chrono::seconds(5));
    auto stream = stub_->CforedStream(&connection);
    ASSERT_TRUE(stream->Write(registration));
    crane::grpc::StreamCtldReply reply;
    ASSERT_TRUE(stream->Read(&reply));
    ASSERT_EQ(reply.type(),
              crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
    EXPECT_TRUE(reply.payload_cfored_reg_ack().ok());
    EXPECT_TRUE(
        reply.payload_cfored_reg_ack().step_accept_ack_protocol());
    if (attempt == 2) fault->fail_write = false;
    ASSERT_TRUE(stream->Write(completion));
    if (attempt < 2) {
      EXPECT_FALSE(stream->Read(&reply));
      EXPECT_TRUE(stream->Finish().ok());
      EXPECT_TRUE(step->completion_persistence_pending);
      if (attempt == 0) {
        StepStatusChangeContext ready;
        step->StepStatusChange(crane::grpc::Starting, 0, "", "a", {}, &ready);
        step->StepStatusChange(crane::grpc::Starting, 0, "", "b", {}, &ready);
        EXPECT_EQ(step->Status(), crane::grpc::Completing);
        EXPECT_TRUE(ready.craned_step_exec_map.empty());
        StepStatusChangeContext stopped;
        step->StepStatusChange(crane::grpc::Completing, 0, "", "a", {},
                               &stopped);
        step->StepStatusChange(crane::grpc::Completing, 0, "", "b", {},
                               &stopped);
      }
    } else {
      ASSERT_TRUE(stream->Read(&reply));
      EXPECT_EQ(reply.type(),
                crane::grpc::StreamCtldReply::JOB_COMPLETION_ACK_REPLY);
      EXPECT_FALSE(step->completion_persistence_pending);
      ASSERT_TRUE(stream->Write(barrier));
      ASSERT_TRUE(stream->Read(&reply));
      EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::STEP_META_REPLY);
      connection.TryCancel();
      stream->Finish();
    }
  }
  const auto db_id = step->StepDbId();
  g_embedded_db_client.reset();
  g_embedded_db_client = MakeEmbeddedDbClient();
  ASSERT_TRUE(g_embedded_db_client->Init((db_dir_ / "jobs").string()));
  crane::grpc::StepInEmbeddedDb stored;
  ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(0, db_id, &stored));
  EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Completing);
  EXPECT_EQ(stored.runtime_attr().pending_final_status(),
            crane::grpc::Completed);
}

TEST_F(CforedStreamTest, ReconcilesPendingStepsOnEveryRegistration) {
  auto job = std::make_unique<JobInCtld>();
  job->SetJobId(42);
  job->type = crane::grpc::Batch;
  for (const auto [step_id, status] :
       {std::pair{2U, crane::grpc::Pending},
        std::pair{3U, crane::grpc::Cancelled}}) {
    crane::grpc::StepInEmbeddedDb record;
    auto* request = record.mutable_step_to_ctld();
    request->set_job_id(42);
    request->set_type(crane::grpc::Interactive);
    request->mutable_interactive_meta()->set_cfored_name("login");
    request->mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
    auto* runtime = record.mutable_runtime_attr();
    runtime->set_step_id(step_id);
    runtime->set_step_type(crane::grpc::COMMON);
    runtime->set_status(status);
    runtime->set_pending_final_status(crane::grpc::Invalid);
    auto step = std::make_unique<CommonStepInCtld>();
    step->RecoverFromDb(*job, record);
    job->AddStep(std::move(step));
  }
  RestoreSteps(*job);
  InstallJob(std::move(job));

  crane::grpc::StreamCforedRequest registration, barrier;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  auto* payload = registration.mutable_payload_cfored_reg();
  payload->set_cfored_name("login");
  payload->set_step_accept_ack_protocol(true);
  auto& pending = *payload->mutable_pending_steps();
  for (const auto step_id : {2U, 3U, 4U}) pending[42].add_steps(step_id);
  pending[99].add_steps(2);
  barrier.set_type(crane::grpc::StreamCforedRequest::STEP_META_REQUEST);
  barrier.mutable_payload_step_meta_req()->set_job_id(999);

  // A successful send is not proof of receipt. Without a completion request,
  // the same retained IDs must be reconciled again on the next connection.
  for (int attempt = 0; attempt < 2; ++attempt) {
    SCOPED_TRACE(attempt);
    grpc::ClientContext connection;
    connection.set_deadline(std::chrono::system_clock::now() +
                            std::chrono::seconds(5));
    auto stream = stub_->CforedStream(&connection);
    ASSERT_TRUE(stream->Write(registration));
    crane::grpc::StreamCtldReply reply;
    ASSERT_TRUE(stream->Read(&reply));
    ASSERT_EQ(reply.type(),
              crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
    EXPECT_TRUE(reply.payload_cfored_reg_ack().ok());
    EXPECT_TRUE(reply.payload_cfored_reg_ack().pending_step_recovery());
    EXPECT_TRUE(reply.payload_cfored_reg_ack().step_accept_ack_protocol());
    ASSERT_TRUE(stream->Write(barrier));
    std::set<std::pair<job_id_t, step_id_t>> cancelled;
    while (true) {
      ASSERT_TRUE(stream->Read(&reply));
      if (reply.type() == crane::grpc::StreamCtldReply::STEP_META_REPLY) break;
      ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::JOB_CANCEL_REQUEST);
      const auto& cancel = reply.payload_job_cancel_request();
      EXPECT_TRUE(cancelled.emplace(cancel.job_id(), cancel.step_id()).second);
    }
    // The recovered Pending step stays attached; terminal, absent-step and
    // absent-job records must not leave their original clients waiting.
    EXPECT_EQ(cancelled,
              (std::set<std::pair<job_id_t, step_id_t>>{
                  {42, 3}, {42, 4}, {99, 2}}));
    connection.TryCancel();
    stream->Finish();
  }
}

TEST_F(CforedStreamTest, PendingReconciliationCannotCompleteForeignWork) {
  auto* step = InstallConfiguringStep();
  auto pending_job = std::make_unique<JobInCtld>();
  pending_job->SetJobId(43);
  pending_job->SetStatus(crane::grpc::Pending);
  pending_job->type = crane::grpc::Interactive;
  InteractiveMeta meta{};
  meta.cfored_name = "login";
  meta.interactive_type = crane::grpc::Crun;
  pending_job->meta = std::move(meta);
  InstallPendingJob(std::move(pending_job));
  grpc::ClientContext connection;
  connection.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
  auto stream = stub_->CforedStream(&connection);
  crane::grpc::StreamCforedRequest registration;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  auto* payload = registration.mutable_payload_cfored_reg();
  payload->set_cfored_name("other-login");
  payload->set_step_accept_ack_protocol(true);
  (*payload->mutable_pending_steps())[42].add_steps(2);
  (*payload->mutable_pending_steps())[43].add_steps(kPrimaryStepId);
  ASSERT_TRUE(stream->Write(registration));
  crane::grpc::StreamCtldReply reply;
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  std::set<std::pair<job_id_t, step_id_t>> cancelled;
  for (int i = 0; i < 2; ++i) {
    ASSERT_TRUE(stream->Read(&reply));
    ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::JOB_CANCEL_REQUEST);
    const auto& cancel = reply.payload_job_cancel_request();
    EXPECT_TRUE(cancelled.emplace(cancel.job_id(), cancel.step_id()).second);
  }
  ASSERT_EQ(cancelled,
            (std::set<std::pair<job_id_t, step_id_t>>{
                {42, 2}, {43, kPrimaryStepId}}));

  // Completing a missing-ID cancellation must not terminate another owner's
  // running step or pending job, even if the payload claims that owner's name.
  for (const auto& [job_id, step_id] : cancelled) {
    crane::grpc::StreamCforedRequest completion;
    completion.set_type(crane::grpc::StreamCforedRequest::JOB_COMPLETION_REQUEST);
    completion.mutable_payload_job_complete_req()->set_cfored_name("login");
    completion.mutable_payload_job_complete_req()->set_job_id(job_id);
    completion.mutable_payload_job_complete_req()->set_step_id(step_id);
    ASSERT_TRUE(stream->Write(completion));
    ASSERT_TRUE(stream->Read(&reply));
    ASSERT_EQ(reply.type(),
              crane::grpc::StreamCtldReply::JOB_COMPLETION_ACK_REPLY);
    EXPECT_EQ(reply.payload_job_completion_ack().job_id(), job_id);
    EXPECT_EQ(reply.payload_job_completion_ack().step_id(), step_id);
  }
  connection.TryCancel();
  stream->Finish();

  auto* retained_job = FindPendingJob(43);
  ASSERT_NE(retained_job, nullptr);
  EXPECT_EQ(retained_job->Status(), crane::grpc::Pending);
  EXPECT_FALSE(std::get<InteractiveMeta>(retained_job->meta)
                   .has_been_cancelled_on_front_end.load());
  EXPECT_EQ(step->Status(), crane::grpc::Configuring);
  EXPECT_FALSE(step->PendingFinalStatus().has_value());
  ASSERT_TRUE(step->ia_meta.has_value());
  EXPECT_FALSE(step->ia_meta->has_been_cancelled_on_front_end.load());
  crane::grpc::StepInEmbeddedDb persisted;
  ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(
      0, step->StepDbId(), &persisted));
  EXPECT_EQ(persisted.runtime_attr().status(), crane::grpc::Configuring);
  EXPECT_EQ(persisted.runtime_attr().pending_final_status(),
            crane::grpc::Invalid);
}

TEST_F(CforedStreamTest, RecoveredPendingOwnerIsCancelledOnGracefulExit) {
  auto job = std::make_unique<JobInCtld>();
  job->SetJobId(42);
  job->type = crane::grpc::Batch;
  ResourceInNodeV3 node;
  node.GetCpuSet().cpu_count = cpu_t{2};
  ResourceV3 allocation;
  allocation.AddResourceInNode("node", node);
  job->SetAllocatedRes(ResourceV3(allocation));
  job->SetStepResAvail(allocation);
  crane::grpc::StepInEmbeddedDb record;
  auto* request = record.mutable_step_to_ctld();
  request->set_job_id(42);
  request->set_type(crane::grpc::Interactive);
  request->mutable_interactive_meta()->set_cfored_name("login");
  request->mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
  auto* runtime = record.mutable_runtime_attr();
  runtime->set_step_type(crane::grpc::COMMON);
  runtime->set_status(crane::grpc::Pending);
  runtime->set_pending_final_status(crane::grpc::Invalid);
  auto step = std::make_unique<CommonStepInCtld>();
  step->RecoverFromDb(*job, record);
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({step.get()}));
  const auto step_id = step->StepId();
  job->AddStep(std::move(step));
  auto* recovered = job.get();
  RestoreSteps(*recovered);
  InstallJob(std::move(job));

  grpc::ClientContext connection;
  connection.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
  auto stream = stub_->CforedStream(&connection);
  crane::grpc::StreamCforedRequest request_to_ctld;
  request_to_ctld.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  auto* reg = request_to_ctld.mutable_payload_cfored_reg();
  reg->set_cfored_name("login");
  reg->set_step_accept_ack_protocol(true);
  (*reg->mutable_pending_steps())[42].add_steps(step_id);
  ASSERT_TRUE(stream->Write(request_to_ctld));
  crane::grpc::StreamCtldReply reply;
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  ASSERT_NE(recovered->GetStep(step_id), nullptr);
  EXPECT_TRUE(recovered->GetStep(step_id)->ia_meta.has_value());
  request_to_ctld.set_type(crane::grpc::StreamCforedRequest::CFORED_GRACEFUL_EXIT);
  ASSERT_TRUE(stream->Write(request_to_ctld));
  ASSERT_TRUE(stream->Read(&reply));
  EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::CFORED_GRACEFUL_EXIT_ACK);
  EXPECT_TRUE(stream->Finish().ok());
  // Graceful cleanup discovers this step through the restored cfored owner map.
  EXPECT_EQ(recovered->GetStep(step_id), nullptr);
  EXPECT_EQ(recovered->StepResAvail().At("node").GetCpuSet().cpu_count,
            cpu_t{2});
}

TEST_F(CforedStreamTest, RestoredAllocationIsNotReplayedOrDisclosed) {
  auto make_record = [](job_id_t job_id, const std::string& owner) {
    crane::grpc::StepInEmbeddedDb record;
    auto* request = record.mutable_step_to_ctld();
    request->set_job_id(job_id);
    request->set_ntasks(3);
    request->set_type(crane::grpc::Interactive);
    request->mutable_interactive_meta()->set_cfored_name(owner);
    request->mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
    auto* runtime = record.mutable_runtime_attr();
    runtime->set_step_id(2);
    runtime->set_step_type(crane::grpc::COMMON);
    runtime->set_status(crane::grpc::Configuring);
    runtime->set_pending_final_status(crane::grpc::Invalid);
    runtime->add_craned_ids("a");
    runtime->add_craned_ids("b");
    auto* layout = runtime->mutable_craned_task_map();
    (*layout)["a"].add_task_ids(0);
    (*layout)["a"].add_task_ids(2);
    (*layout)["b"].add_task_ids(1);
    return record;
  };
  // Restore before registration: no layout is sent on registration.
  JobInCtld job;
  job.SetJobId(42);
  auto record = make_record(42, "login");
  CommonStepInCtld step;
  step.RecoverFromDb(job, record);
  controller_.RestoreInteractiveStep(&step);
  grpc::ClientContext first_context;
  auto first_stream = OpenCforedStream(&first_context, "login");
  BarrierAndClose(&first_context, first_stream.get());
  ASSERT_TRUE(step.ia_meta.has_value());

  // Reconnecting with the same owner replaces the writer. The previously
  // unacknowledged layout must not be disclosed to the new stream.
  grpc::ClientContext second_context;
  auto second_stream = OpenCforedStream(&second_context, "login");
  BarrierAndClose(&second_context, second_stream.get());

  // A live writer installing a restored step must not emit its layout either.
  grpc::ClientContext third_context;
  auto third_stream = OpenCforedStream(&third_context, "other");
  JobInCtld other_job;
  other_job.SetJobId(43);
  auto other_record = make_record(43, "other");
  CommonStepInCtld other_step;
  other_step.RecoverFromDb(other_job, other_record);
  controller_.RestoreInteractiveStep(&other_step);
  BarrierAndClose(&third_context, third_stream.get());
}

TEST_F(CforedStreamTest, ReportedAllocatedStepIsCancelledWithoutAllocation) {
  auto* step = InstallConfiguringStep();
  grpc::ClientContext connection;
  connection.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
  auto stream = stub_->CforedStream(&connection);
  crane::grpc::StreamCforedRequest registration;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  auto* reg = registration.mutable_payload_cfored_reg();
  reg->set_cfored_name("login");
  reg->set_step_accept_ack_protocol(true);
  (*reg->mutable_pending_steps())[42].add_steps(2);
  ASSERT_TRUE(stream->Write(registration));
  crane::grpc::StreamCtldReply reply;
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  EXPECT_TRUE(reply.payload_cfored_reg_ack().pending_step_recovery());
  EXPECT_TRUE(reply.payload_cfored_reg_ack().step_accept_ack_protocol());
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::JOB_CANCEL_REQUEST);
  EXPECT_EQ(reply.payload_job_cancel_request().job_id(), 42);
  EXPECT_EQ(reply.payload_job_cancel_request().step_id(), 2);
  // No success allocation precedes the cancellation. The frontend intent is
  // recorded immediately so its completion is released as a cancellation;
  // durable terminal state still waits for that completion unless already
  // persisted as a completion intent.
  EXPECT_EQ(step->Status(), crane::grpc::Configuring);
  ASSERT_TRUE(step->ia_meta.has_value());
  EXPECT_TRUE(step->ia_meta->has_been_cancelled_on_front_end.load());
  crane::grpc::StreamCforedRequest completion;
  completion.set_type(crane::grpc::StreamCforedRequest::JOB_COMPLETION_REQUEST);
  completion.mutable_payload_job_complete_req()->set_job_id(42);
  completion.mutable_payload_job_complete_req()->set_step_id(2);
  ASSERT_TRUE(stream->Write(completion));
  crane::grpc::StreamCforedRequest barrier;
  barrier.set_type(crane::grpc::StreamCforedRequest::STEP_META_REQUEST);
  barrier.mutable_payload_step_meta_req()->set_job_id(999);
  ASSERT_TRUE(stream->Write(barrier));
  ASSERT_TRUE(stream->Read(&reply));
  EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::STEP_META_REPLY);
  EXPECT_TRUE(step->PendingFinalStatus().has_value());
  EXPECT_TRUE(step->ia_meta->has_been_cancelled_on_front_end.load());
  crane::grpc::StepInEmbeddedDb persisted;
  ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(
      0, step->StepDbId(), &persisted));
  EXPECT_TRUE(persisted.runtime_attr().pending_final_status() !=
              crane::grpc::Invalid);
  connection.TryCancel();
  stream->Finish();
}

TEST_F(CforedStreamTest,
       ControllerRestartRetainsReportedPendingAndPersistsReceipt) {
  auto job = std::make_unique<JobInCtld>();
  job->SetJobId(42);
  job->type = crane::grpc::Batch;
  step_db_id_t db_ids[5]{};
  auto add_pending = [&](uint32_t step_id, bool confirmed) {
    crane::grpc::StepInEmbeddedDb record;
    auto* request = record.mutable_step_to_ctld();
    request->set_job_id(42);
    request->set_type(crane::grpc::Interactive);
    request->mutable_interactive_meta()->set_cfored_name("login");
    request->mutable_interactive_meta()->set_interactive_type(
        crane::grpc::Crun);
    auto* runtime = record.mutable_runtime_attr();
    runtime->set_step_id(step_id);
    runtime->set_step_type(crane::grpc::COMMON);
    runtime->set_status(crane::grpc::Pending);
    runtime->set_pending_final_status(crane::grpc::Invalid);
    runtime->set_frontend_received_step_id(confirmed);
    auto step = std::make_unique<CommonStepInCtld>();
    step->RecoverFromDb(*job, record);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({step.get()}));
    EXPECT_EQ(step->StepId(), step_id);
    db_ids[step_id] = step->StepDbId();
    job->AddStep(std::move(step));
  };
  add_pending(2, true);
  add_pending(3, false);
  add_pending(4, false);
  RestoreSteps(*job);
  InstallJob(std::move(job));

  grpc::ClientContext connection;
  connection.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
  auto stream = stub_->CforedStream(&connection);
  crane::grpc::StreamCforedRequest registration;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  auto* reg = registration.mutable_payload_cfored_reg();
  reg->set_cfored_name("login");
  reg->set_step_accept_ack_protocol(true);
  (*reg->mutable_pending_steps())[42].add_steps(2);
  (*reg->mutable_pending_steps())[42].add_steps(3);
  ASSERT_TRUE(stream->Write(registration));
  crane::grpc::StreamCtldReply reply;
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  EXPECT_TRUE(reply.payload_cfored_reg_ack().ok());
  EXPECT_TRUE(reply.payload_cfored_reg_ack().pending_step_recovery());
  EXPECT_TRUE(reply.payload_cfored_reg_ack().step_accept_ack_protocol());
  crane::grpc::StreamCforedRequest barrier;
  barrier.set_type(crane::grpc::StreamCforedRequest::STEP_META_REQUEST);
  barrier.mutable_payload_step_meta_req()->set_job_id(999);
  ASSERT_TRUE(stream->Write(barrier));
  ASSERT_TRUE(stream->Read(&reply));
  EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::STEP_META_REPLY);

  auto* running = FindRunningJob(42);
  ASSERT_NE(running, nullptr);
  ASSERT_NE(running->GetStep(2), nullptr);
  ASSERT_NE(running->GetStep(3), nullptr);
  EXPECT_EQ(running->GetStep(4), nullptr);
  auto pending_cancel = DequeueSinglePendingStepCancel();
  ASSERT_NE(pending_cancel, nullptr);
  EXPECT_EQ(pending_cancel->job_id, 42);
  EXPECT_EQ(pending_cancel->StepId(), 4);

  crane::grpc::StreamCforedRequest accept;
  accept.set_type(crane::grpc::StreamCforedRequest::STEP_ACCEPT_ACK);
  accept.mutable_payload_step_accept_ack()->set_job_id(42);
  accept.mutable_payload_step_accept_ack()->set_step_id(3);
  ASSERT_TRUE(stream->Write(accept));
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::STEP_ACCEPT_ACK_REPLY);
  EXPECT_TRUE(reply.payload_step_accept_ack_reply().ok());
  EXPECT_EQ(reply.payload_step_accept_ack_reply().job_id(), 42);
  EXPECT_EQ(reply.payload_step_accept_ack_reply().step_id(), 3);
  auto* step3 = FindRunningStep(42, 3);
  ASSERT_NE(step3, nullptr);
  EXPECT_TRUE(step3->RuntimeAttr().frontend_received_step_id());
  connection.TryCancel();
  stream->Finish();

  // Reopen the store to verify both receipts survived a controller restart.
  g_embedded_db_client.reset();
  g_embedded_db_client = MakeEmbeddedDbClient();
  ASSERT_TRUE(
      g_embedded_db_client->Init((db_dir_ / "jobs").string()));
  for (const auto step_id : {2U, 3U}) {
    crane::grpc::StepInEmbeddedDb stored;
    ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(
        0, db_ids[step_id], &stored));
    EXPECT_TRUE(stored.runtime_attr().frontend_received_step_id());
  }
  crane::grpc::StepInEmbeddedDb stored4;
  ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(0, db_ids[4], &stored4));
  EXPECT_FALSE(stored4.runtime_attr().frontend_received_step_id());
  EXPECT_EQ(stored4.runtime_attr().pending_final_status(),
            crane::grpc::Cancelled);
}

TEST_F(CforedStreamTest, StepAcceptAckPersistsReceiptAndRetriesOnDbFailure) {
  InstallStepHostJob(42);
  grpc::ClientContext connection;
  connection.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
  auto stream = stub_->CforedStream(&connection);
  crane::grpc::StreamCforedRequest registration;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  auto* reg = registration.mutable_payload_cfored_reg();
  reg->set_cfored_name("login");
  reg->set_step_accept_ack_protocol(true);
  ASSERT_TRUE(stream->Write(registration));
  crane::grpc::StreamCtldReply reply;
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);

  crane::grpc::StreamCforedRequest step_request;
  step_request.set_type(crane::grpc::StreamCforedRequest::STEP_REQUEST);
  step_request.mutable_payload_step_req()->set_cfored_name("forged");
  step_request.mutable_payload_step_req()->set_pid(123);
  *step_request.mutable_payload_step_req()->mutable_step() =
      MakeStepProto(42, "login");
  ASSERT_TRUE(stream->Write(step_request));
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::JOB_ID_REPLY);
  ASSERT_TRUE(reply.payload_job_id_reply().ok())
      << reply.payload_job_id_reply().failure_reason();
  const auto step_id = reply.payload_job_id_reply().step_id();
  auto* step = FindRunningStep(42, step_id);
  ASSERT_NE(step, nullptr);
  const auto step_db_id = step->StepDbId();

  auto* fault = InjectFault();
  fault->fail_write = true;
  crane::grpc::StreamCforedRequest accept;
  accept.set_type(crane::grpc::StreamCforedRequest::STEP_ACCEPT_ACK);
  accept.mutable_payload_step_accept_ack()->set_job_id(42);
  accept.mutable_payload_step_accept_ack()->set_step_id(step_id);
  ASSERT_TRUE(stream->Write(accept));
  // A failed persistence is not acknowledged; the stream closes so cfored
  // retries the still-unconfirmed step after registration.
  EXPECT_FALSE(stream->Read(&reply));
  EXPECT_TRUE(stream->Finish().ok());
  EXPECT_FALSE(step->RuntimeAttr().frontend_received_step_id());
  crane::grpc::StepInEmbeddedDb stored;
  ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(0, step_db_id, &stored));
  EXPECT_FALSE(stored.runtime_attr().frontend_received_step_id());

  fault->fail_write = false;
  (*registration.mutable_payload_cfored_reg()->mutable_pending_steps())[42]
      .add_steps(step_id);
  grpc::ClientContext resumed_context;
  resumed_context.set_deadline(std::chrono::system_clock::now() +
                               std::chrono::seconds(5));
  auto resumed = stub_->CforedStream(&resumed_context);
  ASSERT_TRUE(resumed->Write(registration));
  ASSERT_TRUE(resumed->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  ASSERT_TRUE(resumed->Write(accept));
  ASSERT_TRUE(resumed->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::STEP_ACCEPT_ACK_REPLY);
  EXPECT_TRUE(reply.payload_step_accept_ack_reply().ok());
  EXPECT_EQ(reply.payload_step_accept_ack_reply().job_id(), 42);
  EXPECT_EQ(reply.payload_step_accept_ack_reply().step_id(), step_id);
  EXPECT_TRUE(step->RuntimeAttr().frontend_received_step_id());
  ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(0, step_db_id, &stored));
  EXPECT_TRUE(stored.runtime_attr().frontend_received_step_id());
  // Repeated confirmation is idempotent.
  ASSERT_TRUE(resumed->Write(accept));
  ASSERT_TRUE(resumed->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::STEP_ACCEPT_ACK_REPLY);
  EXPECT_TRUE(reply.payload_step_accept_ack_reply().ok());

  // A different frontend cannot confirm another owner's step or a missing one.
  grpc::ClientContext other_context;
  other_context.set_deadline(std::chrono::system_clock::now() +
                             std::chrono::seconds(5));
  auto other = stub_->CforedStream(&other_context);
  crane::grpc::StreamCforedRequest other_registration;
  other_registration.set_type(
      crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  other_registration.mutable_payload_cfored_reg()->set_cfored_name("other");
  other_registration.mutable_payload_cfored_reg()
      ->set_step_accept_ack_protocol(true);
  ASSERT_TRUE(other->Write(other_registration));
  ASSERT_TRUE(other->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  ASSERT_TRUE(other->Write(accept));
  ASSERT_TRUE(other->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::STEP_ACCEPT_ACK_REPLY);
  EXPECT_FALSE(reply.payload_step_accept_ack_reply().ok());
  EXPECT_FALSE(reply.payload_step_accept_ack_reply().failure_reason().empty());
  auto missing = accept;
  missing.mutable_payload_step_accept_ack()->set_job_id(999);
  ASSERT_TRUE(other->Write(missing));
  ASSERT_TRUE(other->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::STEP_ACCEPT_ACK_REPLY);
  EXPECT_FALSE(reply.payload_step_accept_ack_reply().ok());
  EXPECT_FALSE(reply.payload_step_accept_ack_reply().failure_reason().empty());
  other_context.TryCancel();
  other->Finish();
  resumed_context.TryCancel();
  resumed->Finish();
}

TEST_F(CforedStreamTest, CanonicalizesStepOwnerToRegisteredCfored) {
  InstallStepHostJob(42);
  grpc::ClientContext connection;
  connection.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
  auto stream = stub_->CforedStream(&connection);
  crane::grpc::StreamCforedRequest registration;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  auto* reg = registration.mutable_payload_cfored_reg();
  reg->set_cfored_name("login");
  reg->set_step_accept_ack_protocol(true);
  ASSERT_TRUE(stream->Write(registration));
  crane::grpc::StreamCtldReply reply;
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);

  crane::grpc::StreamCforedRequest step_request;
  step_request.set_type(crane::grpc::StreamCforedRequest::STEP_REQUEST);
  step_request.mutable_payload_step_req()->set_cfored_name("forged");
  step_request.mutable_payload_step_req()->set_pid(123);
  *step_request.mutable_payload_step_req()->mutable_step() =
      MakeStepProto(42, "victim");
  ASSERT_TRUE(stream->Write(step_request));
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::JOB_ID_REPLY);
  ASSERT_TRUE(reply.payload_job_id_reply().ok())
      << reply.payload_job_id_reply().failure_reason();
  EXPECT_EQ(reply.payload_job_id_reply().job_id(), 42);
  const auto step_id = reply.payload_job_id_reply().step_id();
  auto* step = FindRunningStep(42, step_id);
  ASSERT_NE(step, nullptr);
  ASSERT_TRUE(step->ia_meta.has_value());
  EXPECT_EQ(step->ia_meta->cfored_name, "login");
  EXPECT_EQ(step->StepToCtld().interactive_meta().cfored_name(), "login");
  EXPECT_FALSE(step->RuntimeAttr().frontend_received_step_id());
  crane::grpc::StepInEmbeddedDb stored;
  ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(
      0, step->StepDbId(), &stored));
  EXPECT_EQ(stored.step_to_ctld().interactive_meta().cfored_name(), "login");
  EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Pending);
  EXPECT_FALSE(stored.runtime_attr().frontend_received_step_id());
  connection.TryCancel();
  stream->Finish();
}

TEST_F(CforedStreamTest,
       LegacyClientIsNotReconciledAndStepRequestsAreRejected) {
  InstallStepHostJob(42);
  grpc::ClientContext connection;
  connection.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
  auto stream = stub_->CforedStream(&connection);
  crane::grpc::StreamCforedRequest registration;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  auto* reg = registration.mutable_payload_cfored_reg();
  reg->set_cfored_name("login");
  // Old frontend does not declare the receipt protocol. Even a reported
  // missing step must not be reconciled under the new contract.
  (*reg->mutable_pending_steps())[99].add_steps(2);
  ASSERT_TRUE(stream->Write(registration));
  crane::grpc::StreamCtldReply reply;
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  EXPECT_TRUE(reply.payload_cfored_reg_ack().ok());
  EXPECT_FALSE(reply.payload_cfored_reg_ack().pending_step_recovery());
  EXPECT_FALSE(reply.payload_cfored_reg_ack().step_accept_ack_protocol());
  crane::grpc::StreamCforedRequest barrier;
  barrier.set_type(crane::grpc::StreamCforedRequest::STEP_META_REQUEST);
  barrier.mutable_payload_step_meta_req()->set_job_id(999);
  ASSERT_TRUE(stream->Write(barrier));
  ASSERT_TRUE(stream->Read(&reply));
  EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::STEP_META_REPLY);

  crane::grpc::StreamCforedRequest step_request;
  step_request.set_type(crane::grpc::StreamCforedRequest::STEP_REQUEST);
  step_request.mutable_payload_step_req()->set_pid(123);
  *step_request.mutable_payload_step_req()->mutable_step() =
      MakeStepProto(42, "login");
  ASSERT_TRUE(stream->Write(step_request));
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::JOB_ID_REPLY);
  EXPECT_FALSE(reply.payload_job_id_reply().ok());
  EXPECT_FALSE(reply.payload_job_id_reply().failure_reason().empty());
  auto* running = FindRunningJob(42);
  ASSERT_NE(running, nullptr);
  EXPECT_TRUE(running->Steps().empty());
  connection.TryCancel();
  stream->Finish();
}

TEST_F(CforedStreamTest, ReplaysFailedCompletionAckOnce) {
  crane::grpc::StreamCforedRequest registration;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  auto* reg = registration.mutable_payload_cfored_reg();
  reg->set_cfored_name("login");
  reg->set_step_accept_ack_protocol(true);
  crane::grpc::StreamCforedRequest barrier;
  barrier.set_type(crane::grpc::StreamCforedRequest::STEP_META_REQUEST);
  barrier.mutable_payload_step_meta_req()->set_job_id(999);
  barrier.mutable_payload_step_meta_req()->set_step_id(999);

  for (int attempt = 0; attempt < 3; ++attempt) {
    grpc::ClientContext connection;
    connection.set_deadline(std::chrono::system_clock::now() +
                            std::chrono::seconds(5));
    auto stream = stub_->CforedStream(&connection);
    ASSERT_TRUE(stream->Write(registration));
    crane::grpc::StreamCtldReply reply;
    ASSERT_TRUE(stream->Read(&reply));
    ASSERT_EQ(reply.type(),
              crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
    if (attempt == 0) {
      ASSERT_TRUE(stream->Write(barrier));
      ASSERT_TRUE(stream->Read(&reply));
      ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::STEP_META_REPLY);
      // Force the handler's ACK write to fail without depending on transport
      // buffering. The following metadata request makes the server close the
      // stream, proving it has processed the completion before reconnecting.
      InvalidateWriter();
      crane::grpc::StreamCforedRequest completion;
      completion.set_type(
          crane::grpc::StreamCforedRequest::JOB_COMPLETION_REQUEST);
      completion.mutable_payload_job_complete_req()->set_job_id(42);
      completion.mutable_payload_job_complete_req()->set_step_id(2);
      ASSERT_TRUE(stream->Write(completion));
      ASSERT_TRUE(stream->Write(barrier));
      EXPECT_FALSE(stream->Read(&reply));
      EXPECT_TRUE(stream->Finish().ok());
      continue;
    }
    ASSERT_TRUE(stream->Write(barrier));
    ASSERT_TRUE(stream->Read(&reply));
    if (attempt == 1) {
      ASSERT_EQ(reply.type(),
                crane::grpc::StreamCtldReply::JOB_COMPLETION_ACK_REPLY);
      EXPECT_EQ(reply.payload_job_completion_ack().job_id(), 42);
      EXPECT_EQ(reply.payload_job_completion_ack().step_id(), 2);
      ASSERT_TRUE(stream->Read(&reply));
    }
    EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::STEP_META_REPLY);
    connection.TryCancel();
    stream->Finish();
  }
}

TEST_F(CforedStreamTest, CompletionAckCarriesRuntimeFailureAfterStepRemoval) {
  auto job = std::make_unique<Ctld::JobInCtld>();
  job->type = crane::grpc::Batch;
  job->SetJobId(42);
  crane::grpc::StepInEmbeddedDb snapshot;
  auto* request = snapshot.mutable_step_to_ctld();
  request->set_job_id(42);
  request->set_type(crane::grpc::Interactive);
  request->mutable_interactive_meta()->set_cfored_name("login");
  request->mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
  auto* runtime = snapshot.mutable_runtime_attr();
  runtime->set_step_id(2);
  runtime->set_step_type(crane::grpc::COMMON);
  runtime->set_status(crane::grpc::Running);
  runtime->add_execution_nodes("node");
  runtime->add_running_nodes("node");
  runtime->set_pending_final_status(crane::grpc::Invalid);
  auto step = std::make_unique<Ctld::CommonStepInCtld>();
  step->job = job.get();
  step->RecoverFromDb(*job, snapshot);
  auto* current = step.get();
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({current}));
  current->SetStepId(2);
  ASSERT_EQ(g_embedded_db_client->UpdateRuntimeAttrOfStepIfExists(
                0, current->StepDbId(), current->RuntimeAttr()),
            DbWriteResult::kStored);
  job->AddStep(std::move(step));
  InstallJob(std::move(job));
  controller_.RestoreInteractiveStep(current);

  crane::grpc::StreamCforedRequest registration;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  auto* reg = registration.mutable_payload_cfored_reg();
  reg->set_cfored_name("login");
  reg->set_step_accept_ack_protocol(true);
  grpc::ClientContext connection;
  connection.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
  auto stream = stub_->CforedStream(&connection);
  ASSERT_TRUE(stream->Write(registration));
  crane::grpc::StreamCtldReply reply;
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);

  // Completing with final_status=Failed (e.g. step prepare failure) must record
  // the failure and preserve it even if the step finishes and is removed before
  // cfored sends JOB_COMPLETION_REQUEST.
  StepStatusChangeContext completing_ctx;
  current->StepStatusChange(crane::grpc::Completing,
                            ExitCode::EC_FILE_NOT_FOUND, "prepare failed",
                            "node", {}, &completing_ctx, crane::grpc::Failed);
  EXPECT_EQ(current->PendingFinalStatus(), crane::grpc::Failed);
  EXPECT_EQ(current->PendingFinalExitCode(), ExitCode::EC_FILE_NOT_FOUND);

  StepStatusChangeContext finished_ctx;
  current->StepStatusChange(crane::grpc::Failed, ExitCode::EC_FILE_NOT_FOUND,
                            "prepare failed", "node", {}, &finished_ctx);
  EXPECT_EQ(finished_ctx.step_ptrs.size(), 1u);

  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::JOB_CANCEL_REQUEST);

  crane::grpc::StreamCforedRequest completion;
  completion.set_type(crane::grpc::StreamCforedRequest::JOB_COMPLETION_REQUEST);
  completion.mutable_payload_job_complete_req()->set_job_id(42);
  completion.mutable_payload_job_complete_req()->set_step_id(2);
  ASSERT_TRUE(stream->Write(completion));
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::JOB_COMPLETION_ACK_REPLY);
  const auto& ack = reply.payload_job_completion_ack();
  EXPECT_TRUE(ack.has_status());
  EXPECT_EQ(ack.status(), crane::grpc::Failed);
  EXPECT_EQ(ack.exit_code(), ExitCode::EC_FILE_NOT_FOUND);

  connection.TryCancel();
  stream->Finish();

  // Simulate cfored retrying a completion whose ACK was lost after Write.
  grpc::ClientContext retry;
  retry.set_deadline(std::chrono::system_clock::now() +
                     std::chrono::seconds(5));
  auto reconnected = stub_->CforedStream(&retry);
  ASSERT_TRUE(reconnected->Write(registration));
  ASSERT_TRUE(reconnected->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  ASSERT_TRUE(reconnected->Write(completion));
  ASSERT_TRUE(reconnected->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::JOB_COMPLETION_ACK_REPLY);
  EXPECT_TRUE(reply.payload_job_completion_ack().has_status());
  EXPECT_EQ(reply.payload_job_completion_ack().status(), crane::grpc::Failed);
  EXPECT_EQ(reply.payload_job_completion_ack().exit_code(),
            ExitCode::EC_FILE_NOT_FOUND);
  retry.TryCancel();
  reconnected->Finish();
}

class InteractiveStepRecoveryTest : public CforedStreamTest,
                                    public ::testing::WithParamInterface<int> {
};

TEST_P(InteractiveStepRecoveryTest, NotifiesFrontendAcrossReconnect) {
  // Only persisted protobuf fields survive a controller restart.
  auto job = std::make_unique<Ctld::JobInCtld>();
  job->type = crane::grpc::Batch;
  job->SetJobId(42);
  crane::grpc::StepInEmbeddedDb snapshot;
  auto* request = snapshot.mutable_step_to_ctld();
  request->set_job_id(42);
  request->set_type(crane::grpc::Interactive);
  request->mutable_interactive_meta()->set_cfored_name("login");
  request->mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
  auto* runtime = snapshot.mutable_runtime_attr();
  runtime->set_step_id(2);
  runtime->set_step_type(crane::grpc::COMMON);
  runtime->set_status(GetParam() == 2 ? crane::grpc::Completing
                      : GetParam() == 3 ? crane::grpc::Configuring
                                        : crane::grpc::Running);
  runtime->add_execution_nodes("node");
  runtime->add_running_nodes("node");
  runtime->set_pending_final_status(crane::grpc::Invalid);
  if (GetParam() == 2) runtime->add_completing_nodes("node");
  if (GetParam() == 3) runtime->set_pending_final_status(crane::grpc::Completed);
  crane::grpc::StepInEmbeddedDb persisted;
  ASSERT_TRUE(persisted.ParseFromString(snapshot.SerializeAsString()));
  auto owned_step = std::make_unique<Ctld::CommonStepInCtld>();
  auto* step = owned_step.get();
  step->RecoverFromDb(*job, persisted);
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({step}));
  step->SetStepId(2);
  ASSERT_EQ(g_embedded_db_client->UpdateRuntimeAttrOfStepIfExists(
                0, step->StepDbId(), step->RuntimeAttr()),
            DbWriteResult::kStored);
  job->AddStep(std::move(owned_step));
  InstallJob(std::move(job));
  controller_.RestoreInteractiveStep(step);
  ASSERT_TRUE(step->ia_meta.has_value());
  EXPECT_EQ(step->ia_meta->cfored_name, "login");

  auto complete = [&] {
    Ctld::StepStatusChangeContext context;
    google::protobuf::Timestamp now;
    now.set_seconds(100);
    step->StepStatusChange(crane::grpc::Completing, 0, "", "node", now,
                           &context);
    EXPECT_TRUE(context.craned_step_free_map["node"][42].contains(2));
  };
  if (GetParam() == 1) complete();

  grpc::ClientContext connection;
  connection.set_deadline(std::chrono::system_clock::now() +
                          std::chrono::seconds(5));
  auto stream = stub_->CforedStream(&connection);
  crane::grpc::StreamCforedRequest registration;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  auto* reg = registration.mutable_payload_cfored_reg();
  reg->set_cfored_name("login");
  reg->set_step_accept_ack_protocol(true);
  ASSERT_TRUE(stream->Write(registration));
  crane::grpc::StreamCtldReply reply;
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  EXPECT_TRUE(
      reply.payload_cfored_reg_ack().step_accept_ack_protocol());
  if (GetParam() != 0) {
    ASSERT_TRUE(stream->Read(&reply));
    EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::JOB_CANCEL_REQUEST);
  } else {
    complete();
    ASSERT_TRUE(stream->Read(&reply));
    EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::JOB_CANCEL_REQUEST);
  }
  // Disconnect before confirming receipt; the next registration must replay
  // the notification even if the first transport reported a successful write.
  connection.TryCancel();
  stream->Finish();

  grpc::ClientContext reconnect;
  reconnect.set_deadline(std::chrono::system_clock::now() +
                         std::chrono::seconds(5));
  stream = stub_->CforedStream(&reconnect);
  ASSERT_TRUE(stream->Write(registration));
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(), crane::grpc::StreamCtldReply::JOB_CANCEL_REQUEST);
  EXPECT_EQ(reply.payload_job_cancel_request().job_id(), 42);
  EXPECT_EQ(reply.payload_job_cancel_request().step_id(), 2);
  crane::grpc::StreamCforedRequest completion;
  completion.set_type(crane::grpc::StreamCforedRequest::JOB_COMPLETION_REQUEST);
  completion.mutable_payload_job_complete_req()->set_job_id(42);
  completion.mutable_payload_job_complete_req()->set_step_id(2);
  ASSERT_TRUE(stream->Write(completion));
  if (GetParam() != 3) {
    ASSERT_TRUE(stream->Read(&reply));
    EXPECT_EQ(reply.type(),
              crane::grpc::StreamCtldReply::JOB_COMPLETION_ACK_REPLY);
  } else {
    // Configuring cleanup persists the intent and leaves its completion ACK
    // to the real status transition; verify the request was processed.
    crane::grpc::StreamCforedRequest sync_barrier;
    sync_barrier.set_type(crane::grpc::StreamCforedRequest::STEP_META_REQUEST);
    sync_barrier.mutable_payload_step_meta_req()->set_job_id(999);
    ASSERT_TRUE(stream->Write(sync_barrier));
    ASSERT_TRUE(stream->Read(&reply));
    EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::STEP_META_REPLY);
  }
  reconnect.TryCancel();
  stream->Finish();

  // Confirmed cancellations are removed rather than replayed indefinitely.
  grpc::ClientContext final_connection;
  final_connection.set_deadline(std::chrono::system_clock::now() +
                                std::chrono::seconds(5));
  stream = stub_->CforedStream(&final_connection);
  ASSERT_TRUE(stream->Write(registration));
  ASSERT_TRUE(stream->Read(&reply));
  EXPECT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  crane::grpc::StreamCforedRequest barrier;
  barrier.set_type(crane::grpc::StreamCforedRequest::STEP_META_REQUEST);
  barrier.mutable_payload_step_meta_req()->set_job_id(999);
  barrier.mutable_payload_step_meta_req()->set_step_id(999);
  ASSERT_TRUE(stream->Write(barrier));
  ASSERT_TRUE(stream->Read(&reply));
  EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::STEP_META_REPLY);
  final_connection.TryCancel();
  stream->Finish();
}

INSTANTIATE_TEST_SUITE_P(RestoredStep, InteractiveStepRecoveryTest,
                         ::testing::Values(0, 1, 2, 3), [](const auto& info) {
                           return (std::array{"FinishAfterRegistration",
                                              "FinishBeforeRegistration",
                                              "AlreadyCompleting",
                                              "ConfiguringCleanup"}[info.param]);
                         });

}  // namespace Ctld

namespace Ctld {

class InteractiveStepCompletionTest : public ::testing::Test {
 protected:
  void SetUp() override {
    g_config.PriorityConfig.Type = Config::Priority::Basic;
    g_meta_container = std::make_unique<CranedMetaContainer>();
    g_job_scheduler = std::make_unique<JobScheduler>();
    char path[] = "/tmp/crane-interactive-completion-XXXXXX";
    ASSERT_NE(::mkdtemp(path), nullptr);
    db_dir_ = path;
    OpenDatabase();
  }
  void TearDown() override {
    g_job_scheduler.reset();
    g_meta_container.reset();
    g_embedded_db_client.reset();
    std::filesystem::remove_all(db_dir_);
  }

  void OpenDatabase() {
    g_embedded_db_client = MakeEmbeddedDbClient();
    ASSERT_TRUE(g_embedded_db_client->Init((db_dir_ / "jobs").string()));
  }

  std::filesystem::path db_dir_;

  void InstallJob(std::unique_ptr<JobInCtld> job) {
    g_job_scheduler->m_running_job_map_.emplace(job->JobId(), std::move(job));
  }

  crane::grpc::SubmitContainerStepReply SubmitContainerStep(
      const crane::grpc::SubmitContainerStepRequest& request) {
    const bool enabled = std::exchange(g_config.Container.Enabled, true);
    const bool ready = g_runtime_status.srv_ready.exchange(true);
    absl::Cleanup restore = [&] {
      g_config.Container.Enabled = enabled;
      g_runtime_status.srv_ready.store(ready);
    };
    auto loop = uvw::loop::create();
    auto& scheduler = *g_job_scheduler;
    scheduler.m_submit_step_async_handle_ = loop->resource<uvw::async_handle>();
    absl::Cleanup reset_async_handle = [&] {
      scheduler.m_submit_step_async_handle_.reset();
    };
    scheduler.m_submit_step_async_handle_->on<uvw::async_event>(
        [&](const auto&, auto&) { scheduler.CleanStepSubmitQueueCb_(); });
    auto stop = loop->resource<uvw::async_handle>();
    stop->on<uvw::async_event>([&](const auto&, auto& handle) {
      scheduler.m_submit_step_async_handle_->close();
      handle.close();
    });
    crane::grpc::SubmitContainerStepReply reply;
    auto call = std::async(std::launch::async, [&] {
      absl::Cleanup finish = [&] { stop->send(); };
      CtldServer server;
      CraneCtldServiceImpl service(&server);
      ::grpc::ServerContext context;
      return service.SubmitContainerStep(&context, &request, &reply);
    });
    loop->run();
    EXPECT_TRUE(call.get().ok());
    return reply;
  }

  void CheckCompletionDuringConfiguration(bool cancelled_on_frontend) {
    auto job = std::make_unique<JobInCtld>();
    job->SetJobId(42);
    job->type = crane::grpc::Batch;
    auto step = std::make_unique<CommonStepInCtld>();
    auto* current = step.get();
    step->job = job.get();
    step->job_id = 42;
    step->type = crane::grpc::Interactive;
    step->SetStepId(2);
    step->SetStepType(crane::grpc::COMMON);
    step->SetStatus(crane::grpc::Configuring);
    step->SetExecutionNodes({"node"});
    step->SetConfiguringNodes({"node"});
    step->SetPendingFinalStatus(crane::grpc::Invalid);
    step->MutableStepToCtld()->set_job_id(42);
    step->MutableStepToCtld()->set_type(crane::grpc::Interactive);
    step->MutableStepToCtld()->mutable_interactive_meta()->set_cfored_name(
        "login");
    step->MutableStepToCtld()->mutable_interactive_meta()->set_interactive_type(
        crane::grpc::Crun);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({step.get()}));
    // AppendSteps assigns IDs; use a common-step ID in this scheduler fixture.
    step->SetStepId(2);
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfStep(
        0, step->StepDbId(), step->RuntimeAttr()));
    step->ia_meta.emplace();
    step->ia_meta->cfored_name = "login";
    step->ia_meta->has_been_cancelled_on_front_end = cancelled_on_frontend;
    bool acknowledged = false;
    step->ia_meta->cb_step_cancel = [](auto) {
      FAIL() << "Frontend already completed";
    };
    step->ia_meta->cb_step_completed = [&](auto args) {
      acknowledged = args.send_completion_ack;
    };
    job->AddStep(std::move(step));
    auto& scheduler = *g_job_scheduler;
    InstallJob(std::move(job));
    ASSERT_EQ(scheduler.TerminatePendingOrRunningIaStep(42, 2, "login"),
              CraneErrCode::SUCCESS);
    EXPECT_FALSE(acknowledged);
    EXPECT_EQ(current->PendingFinalStatus(), cancelled_on_frontend
                                                 ? crane::grpc::Cancelled
                                                 : crane::grpc::Completed);
    // A duplicate request must preserve the first completion result.
    ASSERT_EQ(scheduler.TerminatePendingOrRunningIaStep(42, 2, "login"),
              CraneErrCode::SUCCESS);
    EXPECT_EQ(current->PendingFinalStatus(), cancelled_on_frontend
                                                 ? crane::grpc::Cancelled
                                                 : crane::grpc::Completed);

    // Reopen the real store before readiness, then reconstruct from only
    // persisted fields. Completion intent must still prevent execution.
    g_embedded_db_client.reset();
    OpenDatabase();
    crane::grpc::StepInEmbeddedDb persisted;
    ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(0, current->StepDbId(),
                                                        &persisted));
    EXPECT_EQ(persisted.runtime_attr().pending_final_status(),
              cancelled_on_frontend ? crane::grpc::Cancelled
                                    : crane::grpc::Completed);
    CommonStepInCtld recovered;
    recovered.RecoverFromDb(*scheduler.m_running_job_map_.at(42), persisted);
    google::protobuf::Timestamp now;
    now.set_seconds(100);
    StepStatusChangeContext recovered_ready;
    recovered.StepStatusChange(crane::grpc::Starting, 0, "", "node", now,
                               &recovered_ready);
    EXPECT_EQ(recovered.Status(), crane::grpc::Completing);
    EXPECT_TRUE(recovered_ready.craned_step_exec_map.empty());
    EXPECT_TRUE(recovered_ready.craned_cancel_steps["node"][42].contains(2));

    StepStatusChangeContext ready;
    current->StepStatusChange(crane::grpc::Starting, 0, "", "node", now,
                              &ready);
    EXPECT_EQ(current->Status(), crane::grpc::Completing);
    EXPECT_TRUE(ready.craned_step_exec_map.empty());
    EXPECT_TRUE(ready.craned_cancel_steps["node"][42].contains(2));
    StepStatusChangeContext completing;
    current->StepStatusChange(crane::grpc::Completing, 0, "", "node", now,
                              &completing);
    EXPECT_TRUE(acknowledged);
    EXPECT_TRUE(completing.craned_step_free_map["node"][42].contains(2));
    StepStatusChangeContext finished;
    current->StepStatusChange(crane::grpc::Cancelled, ExitCode::EC_TERMINATED,
                              "", "node", now, &finished);
    EXPECT_EQ(current->Status(), cancelled_on_frontend
                                     ? crane::grpc::Cancelled
                                     : crane::grpc::Completed);
    EXPECT_EQ(current->ExitCode(),
              cancelled_on_frontend ? ExitCode::EC_TERMINATED : 0U);
    EXPECT_EQ(scheduler.m_running_job_map_.at(42)->GetStep(2), nullptr);
    EXPECT_EQ(finished.step_ptrs.size(), 1);
  }

  void CheckDisconnectSkipsStaleSteps(bool stale_job) {
    auto& scheduler = *g_job_scheduler;
    auto loop = uvw::loop::create();
    scheduler.m_cancel_job_async_handle_ = loop->resource<uvw::async_handle>();
    absl::Cleanup close = [&] {
      scheduler.m_cancel_job_async_handle_->close();
      loop->run();
    };
    auto job = std::make_unique<JobInCtld>();
    job->SetJobId(42);
    auto step = std::make_unique<CommonStepInCtld>();
    step->job = job.get();
    step->job_id = 42;
    step->type = crane::grpc::Interactive;
    step->SetStepId(2);
    step->SetExecutionNodes({"node"});
    step->SetStatus(crane::grpc::Running);
    step->ia_meta.emplace();
    job->AddStep(std::move(step));
    InstallJob(std::move(job));
    // A stale snapshot can contain either a removed job or a removed sibling.
    std::unordered_map<job_id_t, std::unordered_set<step_id_t>> snapshot{
        {42, {2}}};
    if (stale_job)
      snapshot[99].insert(2);
    else
      snapshot[42].insert(99);
    EXPECT_EQ(scheduler.TerminateRunningStep(snapshot),
              CraneErrCode::ERR_NON_EXISTENT);
    JobScheduler::CancelJobQueueElem queued{
        JobScheduler::CancelRunningJobQueueElem{}};
    EXPECT_FALSE(scheduler.m_cancel_job_queue_.try_dequeue(queued));
    ASSERT_EQ(scheduler.TerminateRunningStep(
                  snapshot, crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT),
              CraneErrCode::SUCCESS);
    ASSERT_TRUE(scheduler.m_cancel_job_queue_.try_dequeue(queued));
    const auto* termination =
        std::get_if<JobScheduler::CancelRunningJobQueueElem>(&queued);
    ASSERT_NE(termination, nullptr);
    EXPECT_EQ(termination->job_id, 42);
    EXPECT_EQ(termination->step_id, 2);
    EXPECT_EQ(termination->craned_id, "node");
    EXPECT_EQ(termination->terminate_source,
              crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
    EXPECT_FALSE(scheduler.m_cancel_job_queue_.try_dequeue(queued));
  }

  std::unique_ptr<CommonStepInCtld> DequeueSinglePendingStepCancel() {
    JobScheduler::CancelJobQueueElem queued{
        JobScheduler::CancelRunningJobQueueElem{}};
    if (!g_job_scheduler->m_cancel_job_queue_.try_dequeue(queued))
      return nullptr;
    auto* pending_cancel =
        std::get_if<JobScheduler::CancelPendingStepQueueElem>(&queued);
    EXPECT_NE(pending_cancel, nullptr);
    JobScheduler::CancelJobQueueElem extra{
        JobScheduler::CancelRunningJobQueueElem{}};
    EXPECT_FALSE(g_job_scheduler->m_cancel_job_queue_.try_dequeue(extra));
    return pending_cancel ? std::move(pending_cancel->step) : nullptr;
  }
};

TEST_F(InteractiveStepCompletionTest,
       ConfiguringPodKeepsCommonReceiptAndPrimaryRpcIds) {
  using namespace crane::grpc;
  JobToCtld request;
  request.set_type(Container);
  request.mutable_batch_meta();
  request.mutable_pod_meta()->set_userns(true);
  request.add_gids(::getgid());
  request.set_uid(::getuid());
  request.set_node_num_min(1);
  request.set_node_num_max(1);
  request.set_ntasks(1);
  request.set_cpus_per_task(1);
  request.set_mem_per_node(1024);
  request.mutable_time_limit()->set_seconds(3600);
  auto allocation = std::make_unique<JobInCtld>();
  auto& job = *allocation;
  job.SetFieldsByJobToCtld(request);
  job.SetJobId(42);
  job.SetStatus(Configuring);
  job.SetPrimaryStepStatus(Invalid);
  job.SetCranedIds({"node"});
  job.executing_craned_ids = {"node"};
  job.SetReqTotalResView(job.req_node_res_view + job.req_task_res_view);
  ::ResourceInNodeV3 capacity;
  capacity.GetCpuSet().cpu_count = cpu_t{1};
  capacity.SetMemoryBytes(1024);
  capacity.SetMemorySwBytes(1024);
  ::ResourceV3 resources;
  resources.AddResourceInNode("node", capacity);
  job.SetStepResAvail(resources);
  job.SetAllocatedRes(std::move(resources));
  auto daemon = std::make_unique<DaemonStepInCtld>();
  daemon->InitFromJob(job);
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon.get()}));
  ASSERT_EQ(daemon->StepId(), kDaemonStepId);
  job.SetDaemonStep(std::move(daemon));
  InstallJob(std::move(allocation));

  SubmitContainerStepRequest submission;
  *submission.mutable_step() = job.DaemonStep()->StepToCtld();
  submission.mutable_step()
      ->mutable_container_meta()
      ->mutable_image()
      ->set_image("worker");
  const auto receipt = SubmitContainerStep(submission);
  ASSERT_TRUE(receipt.ok()) << receipt.code();
  EXPECT_EQ(receipt.job_id(), job.JobId());
  ASSERT_GT(receipt.step_id(), kPrimaryStepId);
  auto* common = job.GetStep(receipt.step_id());
  ASSERT_NE(common, nullptr);
  std::vector<CommonStepInCtld*> scheduled;
  EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 0U);
  EXPECT_TRUE(scheduled.empty());
  EXPECT_EQ(common->Status(), Pending);

  // A Pending Interactive step whose frontend disconnect enters kCleanData
  // cleanup (and a Pending Container step cancelled during DAEMON Configuring)
  // must be erased, queued via CancelPendingStepQueueElem, and never scheduled.
  step_id_t disconnected_step_id{};
  step_id_t cancelled_container_step_id{};
  {
    auto disconnected = std::make_unique<CommonStepInCtld>();
    disconnected->SetFieldsByStepToCtld(job.DaemonStep()->StepToCtld());
    disconnected->type = crane::grpc::Interactive;
    disconnected->SetStepType(COMMON);
    disconnected->SetStatus(Pending);
    disconnected->ntasks_per_node_min = 1;
    disconnected->job = &job;
    disconnected->ia_meta.emplace();
    disconnected->ia_meta->cb_step_cancel = [](auto const&) {};
    disconnected->ia_meta->cb_step_completed = [](auto const&) {};
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({disconnected.get()}));
    disconnected_step_id = disconnected->StepId();
    job.AddStep(std::move(disconnected));
    ASSERT_NE(job.GetStep(disconnected_step_id), nullptr);
    EXPECT_EQ(g_job_scheduler->TerminateRunningStep(
                  {{job.JobId(), {disconnected_step_id}}},
                  crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT),
              CraneErrCode::SUCCESS);
    EXPECT_EQ(job.GetStep(disconnected_step_id), nullptr);

    auto pending_step = DequeueSinglePendingStepCancel();
    ASSERT_NE(pending_step, nullptr);
    EXPECT_EQ(pending_step->job_id, job.JobId());
    EXPECT_EQ(pending_step->StepId(), disconnected_step_id);
    EXPECT_EQ(pending_step->type, crane::grpc::Interactive);
    ASSERT_TRUE(pending_step->ia_meta.has_value());
    EXPECT_TRUE(pending_step->ia_meta->has_been_cancelled_on_front_end);
    EXPECT_FALSE(pending_step->ia_meta->cb_step_cancel);
    EXPECT_FALSE(pending_step->ia_meta->cb_step_completed);
  }
  {
    auto cancelled_container = std::make_unique<CommonStepInCtld>();
    cancelled_container->SetFieldsByStepToCtld(job.DaemonStep()->StepToCtld());
    cancelled_container->type = crane::grpc::Container;
    cancelled_container->SetStepType(COMMON);
    cancelled_container->SetStatus(Pending);
    cancelled_container->ntasks_per_node_min = 1;
    cancelled_container->job = &job;
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({cancelled_container.get()}));
    cancelled_container_step_id = cancelled_container->StepId();
    job.AddStep(std::move(cancelled_container));
    EXPECT_EQ(g_job_scheduler->TerminateRunningStep(
                  {{job.JobId(), {cancelled_container_step_id}}},
                  crane::grpc::TERMINATE_SOURCE_USER_CANCEL),
              CraneErrCode::SUCCESS);
    EXPECT_EQ(job.GetStep(cancelled_container_step_id), nullptr);

    auto pending_step = DequeueSinglePendingStepCancel();
    ASSERT_NE(pending_step, nullptr);
    EXPECT_EQ(pending_step->job_id, job.JobId());
    EXPECT_EQ(pending_step->StepId(), cancelled_container_step_id);
    EXPECT_EQ(pending_step->type, crane::grpc::Container);
  }

  StepStatusChangeContext ready;
  job.DaemonStep()->StepStatusChange(Running, 0, "", "node", {}, &ready);
  ASSERT_EQ(ready.pending_append_steps_jobs, (std::vector<JobInCtld*>{&job}));
  ASSERT_NE(job.PrimaryStep(), nullptr);
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({job.PrimaryStep()}));
  ASSERT_EQ(ready.craned_step_alloc_map.at("node").size(), 1U);
  const auto& primary_rpc = ready.craned_step_alloc_map.at("node").front();
  EXPECT_EQ(primary_rpc.step_type(), PRIMARY);
  EXPECT_EQ(primary_rpc.step_id(), kPrimaryStepId);
  EXPECT_EQ(job.GetStep(primary_rpc.step_id()), job.PrimaryStep());

  ASSERT_EQ(job.SchedulePendingSteps(&scheduled), 3U);
  ASSERT_EQ(scheduled, (std::vector<CommonStepInCtld*>{common}));
  const auto common_rpc = common->GetStepToD("node");
  EXPECT_EQ(common_rpc.step_type(), COMMON);
  EXPECT_EQ(common_rpc.step_id(), receipt.step_id());
  EXPECT_EQ(job.GetStep(common_rpc.step_id()), common);
  for (const auto& rpc : {primary_rpc, common_rpc}) {
    const auto* step = job.GetStep(rpc.step_id());
    ASSERT_NE(step, nullptr);
    StepInEmbeddedDb stored;
    ASSERT_TRUE(
        g_embedded_db_client->FetchStepDataInDb(0, step->StepDbId(), &stored));
    EXPECT_EQ(stored.step_to_ctld().job_id(), rpc.job_id());
    EXPECT_EQ(stored.runtime_attr().step_type(), rpc.step_type());
    EXPECT_EQ(stored.runtime_attr().step_id(), rpc.step_id());
  }

  // Once PRIMARY enters Completing (while DAEMON is still Running), late
  // SubmitContainerStep requests must be rejected without allocating a StepId.
  job.PrimaryStep()->SetStatus(Completing);
  EXPECT_EQ(job.DaemonStep()->Status(), Running);
  const size_t steps_before_reject = job.Steps().size();
  const auto late_reply = SubmitContainerStep(submission);
  EXPECT_FALSE(late_reply.ok());
  EXPECT_EQ(late_reply.code(), CraneErrCode::ERR_INVALID_JOB_ID);
  EXPECT_EQ(late_reply.step_id(), 0U);
  EXPECT_EQ(job.Steps().size(), steps_before_reject);
}

class InteractiveStepFrontendExitTest
    : public InteractiveStepCompletionTest,
      public ::testing::WithParamInterface<bool> {};

TEST_P(InteractiveStepFrontendExitTest, DisconnectSkipsStaleSteps) {
  CheckDisconnectSkipsStaleSteps(GetParam());
}

TEST_P(InteractiveStepFrontendExitTest, ReleasesBeforeSupervisorReady) {
  CheckCompletionDuringConfiguration(GetParam());
}

INSTANTIATE_TEST_SUITE_P(FrontendExit, InteractiveStepFrontendExitTest,
                         ::testing::Bool(), [](const auto& info) {
                           return info.param ? "ServerCancelled"
                                             : "ShellExited";
                         });

}  // namespace Ctld
