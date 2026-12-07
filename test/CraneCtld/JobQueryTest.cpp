// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <absl/cleanup/cleanup.h>
#include <gtest/gtest.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <filesystem>
#include <future>
#include <limits>
#include <list>
#include <set>
#include <string>

#include "Array.h"
#include "Database/EmbeddedDbClient.h"
#include "Database/LegacyEmbeddedDbClient.h"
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

#ifdef CRANE_HAVE_UNQLITE
class ArrayChildQueryTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_EQ(g_embedded_db_client, nullptr);
    char path[] = "/tmp/crane-array-query-XXXXXX";
    ASSERT_NE(::mkdtemp(path), nullptr);
    db_dir_ = path;
    g_embedded_db_client = Ctld::MakeEmbeddedDbClient("Unqlite");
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

#endif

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
  job.set_state_reason(kPrivate);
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
  step->set_state_reason(kPrivate);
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
  expected.clear_state_reason();
  expected.clear_pod_meta();
  expected.clear_io_meta();
  expected.set_query_visibility(QUERY_VISIBILITY_PUBLIC);
  for (auto& step : *expected.mutable_step_info_list()) {
    step.clear_cmd_line();
    step.clear_cwd();
    step.clear_extra_attr();
    step.clear_state_reason();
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
                                       "query_visibility",
                                       "state_reason"});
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
                                                     "query_visibility",
                                                     "state_reason"});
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
    g_embedded_db_client = MakeEmbeddedDbClient("Unqlite");
    ASSERT_TRUE(g_embedded_db_client->Init((db_dir_ / "jobs").string()));
    g_runtime_status.srv_ready.store(true);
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
    g_job_scheduler.reset();
    g_embedded_db_client.reset();
    std::filesystem::remove_all(db_dir_);
  }

  void InstallJob(std::unique_ptr<JobInCtld> job) {
    g_job_scheduler->m_running_job_map_.emplace(job->JobId(), std::move(job));
  }

  void RemoveJob() { g_job_scheduler->m_running_job_map_.erase(42); }

  void InvalidateWriter() {
    controller_.GetStreamProxy("login")->WithWriter(
        [](CforedStreamWriter& writer) { writer.Invalidate(); });
  }

  class FaultStore : public IEmbeddedDb {
   public:
    explicit FaultStore(std::unique_ptr<IEmbeddedDb> store)
        : store_(std::move(store)) {}
    std::expected<void, DbErrorCode> Init(const std::string& path) override {
      return store_->Init(path);
    }
    std::expected<void, DbErrorCode> Close() override {
      return store_->Close();
    }
    std::expected<void, DbErrorCode> Store(txn_id_t txn, const std::string& key,
                                           const void* data,
                                           size_t len) override {
      if (auto hook = std::exchange(before_store, {})) hook();
      if (failure == "store") {
        store_->Abort(txn);
        return std::unexpected(DbErrorCode::OTHER);
      }
      return store_->Store(txn, key, data, len);
    }
    std::expected<size_t, DbErrorCode> Fetch(txn_id_t txn,
                                             const std::string& key, void* data,
                                             size_t* len) override {
      return store_->Fetch(txn, key, data, len);
    }
    std::expected<void, DbErrorCode> Delete(txn_id_t txn,
                                            const std::string& key) override {
      return store_->Delete(txn, key);
    }
    std::expected<txn_id_t, DbErrorCode> Begin() override {
      if (failure == "begin") return std::unexpected(DbErrorCode::OTHER);
      return store_->Begin();
    }
    std::expected<void, DbErrorCode> Commit(txn_id_t txn) override {
      if (failure == "commit") {
        store_->Abort(txn);
        return std::unexpected(DbErrorCode::OTHER);
      }
      return store_->Commit(txn);
    }
    std::expected<void, DbErrorCode> Abort(txn_id_t txn) override {
      return store_->Abort(txn);
    }
    std::expected<void, DbErrorCode> IterateAllKv(KvIterFunc fn) override {
      return store_->IterateAllKv(std::move(fn));
    }
    const std::string& DbPath() override { return store_->DbPath(); }
    std::string failure;
    std::function<void()> before_store;

   private:
    std::unique_ptr<IEmbeddedDb> store_;
  };

  FaultStore* InjectFault() {
    auto& db = static_cast<LegacyEmbeddedDbClient&>(*g_embedded_db_client);
    auto store = std::make_unique<FaultStore>(std::move(db.m_step_var_db_));
    auto* fault = store.get();
    db.m_step_var_db_ = std::move(store);
    return fault;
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
    EXPECT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfStepIfExists(
        0, step->StepDbId(), step->RuntimeAttr()));
    controller_.RestoreInteractiveStep(step.get());
    job->AddStep(std::move(step));
    InstallJob(std::move(job));
    return current;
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

  Ctld::CtldServer controller_;
  std::filesystem::path db_dir_;
  std::unique_ptr<Ctld::CtldForInternalServiceImpl> service_;
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<crane::grpc::CraneCtldForInternal::Stub> stub_;
};

TEST_F(CforedStreamTest, CompletionWaitsForOlderStatusWrite) {
  auto* step = InstallConfiguringStep();
  auto* fault = InjectFault();
  auto old_level = std::exchange(g_config.CraneCtldDebugLevel, "off");
  g_db_client = std::make_unique<MongodbClient>();
  absl::Cleanup cleanup = [&] {
    g_db_client.reset();
    spdlog::drop("mongodb");
    g_runtime_status.db_logger.reset();
    g_config.CraneCtldDebugLevel = std::move(old_level);
  };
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
    return g_job_scheduler->TerminatePendingOrRunningIaStep(42, 2);
  });
  requested.get_future().wait();
  EXPECT_EQ(completion.wait_for(std::chrono::milliseconds(100)),
            std::future_status::timeout);
  release.set_value();
  status_write.get();
  EXPECT_EQ(completion.get(), CraneErrCode::SUCCESS);
  auto db_id = step->StepDbId();
  g_embedded_db_client.reset();
  g_embedded_db_client = MakeEmbeddedDbClient("Unqlite");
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

TEST_F(CforedStreamTest, CompletionRetryRequiresDurableCleanup) {
  for (const auto* failure : {"begin", "store", "commit"}) {
    SCOPED_TRACE(failure);
    // Use a fresh job/store for each failure point.
    auto* step = InstallConfiguringStep();
    auto* fault = InjectFault();
    fault->failure = failure;
    crane::grpc::StreamCforedRequest registration, completion, barrier;
    registration.set_type(
        crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
    registration.mutable_payload_cfored_reg()->set_cfored_name("login");
    completion.set_type(
        crane::grpc::StreamCforedRequest::JOB_COMPLETION_REQUEST);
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
      if (attempt == 2) fault->failure.clear();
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
    g_embedded_db_client = MakeEmbeddedDbClient("Unqlite");
    ASSERT_TRUE(g_embedded_db_client->Init((db_dir_ / "jobs").string()));
    crane::grpc::StepInEmbeddedDb stored;
    ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(0, db_id, &stored));
    EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Completing);
    EXPECT_EQ(stored.runtime_attr().pending_final_status(),
              crane::grpc::Completed);
    // The finished fixture job can now be replaced by the next case.
    RemoveJob();
  }
}

TEST_F(CforedStreamTest, ReplaysFailedCompletionAckOnce) {
  crane::grpc::StreamCforedRequest registration;
  registration.set_type(crane::grpc::StreamCforedRequest::CFORED_REGISTRATION);
  registration.mutable_payload_cfored_reg()->set_cfored_name("login");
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
                                      : crane::grpc::Running);
  runtime->add_execution_nodes("node");
  runtime->add_running_nodes("node");
  runtime->set_pending_final_status(crane::grpc::Invalid);
  if (GetParam() == 2) runtime->add_completing_nodes("node");
  crane::grpc::StepInEmbeddedDb persisted;
  ASSERT_TRUE(persisted.ParseFromString(snapshot.SerializeAsString()));
  auto owned_step = std::make_unique<Ctld::CommonStepInCtld>();
  auto* step = owned_step.get();
  step->RecoverFromDb(*job, persisted);
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({step}));
  step->SetStepId(2);
  ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfStepIfExists(
      0, step->StepDbId(), step->RuntimeAttr()));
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
  registration.mutable_payload_cfored_reg()->set_cfored_name("login");
  ASSERT_TRUE(stream->Write(registration));
  crane::grpc::StreamCtldReply reply;
  ASSERT_TRUE(stream->Read(&reply));
  ASSERT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::CFORED_REGISTRATION_ACK);
  if (GetParam() != 0) {
    ASSERT_TRUE(stream->Read(&reply));
    EXPECT_EQ(reply.type(), crane::grpc::StreamCtldReply::JOB_CANCEL_REQUEST);
  }
  if (GetParam() == 0) {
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
  ASSERT_TRUE(stream->Read(&reply));
  EXPECT_EQ(reply.type(),
            crane::grpc::StreamCtldReply::JOB_COMPLETION_ACK_REPLY);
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
                         ::testing::Values(0, 1, 2), [](const auto& info) {
                           return (std::array{"FinishAfterRegistration",
                                              "FinishBeforeRegistration",
                                              "AlreadyCompleting"}[info.param]);
                         });

}  // namespace Ctld

namespace Ctld {

class InteractiveStepCompletionTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() override {
    g_config.PriorityConfig.Type = Config::Priority::Basic;
    g_job_scheduler = std::make_unique<JobScheduler>();
    char path[] = "/tmp/crane-interactive-completion-XXXXXX";
    ASSERT_NE(::mkdtemp(path), nullptr);
    db_dir_ = path;
    OpenDatabase();
  }
  void TearDown() override {
    g_job_scheduler.reset();
    g_embedded_db_client.reset();
    std::filesystem::remove_all(db_dir_);
  }

  void OpenDatabase() {
    g_embedded_db_client = MakeEmbeddedDbClient("Unqlite");
    ASSERT_TRUE(g_embedded_db_client->Init((db_dir_ / "jobs").string()));
  }

  std::filesystem::path db_dir_;

  void CheckCompletionDuringConfiguration() {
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
    step->ia_meta->has_been_cancelled_on_front_end = GetParam();
    bool acknowledged = false;
    step->ia_meta->cb_step_cancel = [](auto) {
      FAIL() << "Frontend already completed";
    };
    step->ia_meta->cb_step_completed = [&](auto args) {
      acknowledged = args.send_completion_ack;
    };
    job->AddStep(std::move(step));
    auto& scheduler = *g_job_scheduler;
    scheduler.m_running_job_map_.emplace(42, std::move(job));
    ASSERT_EQ(scheduler.TerminatePendingOrRunningIaStep(42, 2),
              CraneErrCode::SUCCESS);
    EXPECT_FALSE(acknowledged);
    EXPECT_EQ(current->PendingFinalStatus(),
              GetParam() ? crane::grpc::Cancelled : crane::grpc::Completed);
    // A duplicate request must preserve the first completion result.
    ASSERT_EQ(scheduler.TerminatePendingOrRunningIaStep(42, 2),
              CraneErrCode::SUCCESS);
    EXPECT_EQ(current->PendingFinalStatus(),
              GetParam() ? crane::grpc::Cancelled : crane::grpc::Completed);

    // Reopen the real store before readiness, then reconstruct from only
    // persisted fields. Completion intent must still prevent execution.
    g_embedded_db_client.reset();
    OpenDatabase();
    crane::grpc::StepInEmbeddedDb persisted;
    ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(0, current->StepDbId(),
                                                        &persisted));
    EXPECT_EQ(persisted.runtime_attr().pending_final_status(),
              GetParam() ? crane::grpc::Cancelled : crane::grpc::Completed);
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
    EXPECT_EQ(current->Status(),
              GetParam() ? crane::grpc::Cancelled : crane::grpc::Completed);
    EXPECT_EQ(current->ExitCode(), GetParam() ? ExitCode::EC_TERMINATED : 0U);
    EXPECT_EQ(scheduler.m_running_job_map_.at(42)->GetStep(2), nullptr);
    EXPECT_EQ(finished.step_ptrs.size(), 1);
  }

  void CheckDisconnectSkipsStaleSteps() {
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
    scheduler.m_running_job_map_.emplace(42, std::move(job));
    // A stale snapshot can contain either a removed job or a removed sibling.
    std::unordered_map<job_id_t, std::unordered_set<step_id_t>> snapshot{
        {42, {2}}};
    if (GetParam())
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
};

TEST_P(InteractiveStepCompletionTest, DisconnectSkipsStaleSteps) {
  CheckDisconnectSkipsStaleSteps();
}

TEST_P(InteractiveStepCompletionTest, ReleasesBeforeSupervisorReady) {
  CheckCompletionDuringConfiguration();
}

INSTANTIATE_TEST_SUITE_P(FrontendExit, InteractiveStepCompletionTest,
                         ::testing::Bool(), [](const auto& info) {
                           return info.param ? "ServerCancelled"
                                             : "ShellExited";
                         });

TEST(JobQueryStateReason, VisibilityControlsAndSanitizesStateReason) {
  auto source = MakeJob();
  source.set_status(crane::grpc::Failed);
  source.set_exit_code(ExitCode::EC_SPAWN_FAILED);
  source.set_state_reason(
      "Failed to open output file '/home/alice/missing/out': "
      "password=top-secret-pw unix:///run/containerd/containerd.sock");
  source.mutable_step_info_list(0)->set_status(crane::grpc::Failed);
  source.mutable_step_info_list(0)->set_state_reason(
      "Failed to pull container image 'private/img:v1': "
      "Bearer secret-token-value");

  // Owner and admin get sanitized state_reason without credentials or sockets.
  for (const auto uid : {1001U, 0U}) {
    const auto details = ProjectJobForQuery(source, uid, uid == 0);
    EXPECT_EQ(details.query_visibility(), QUERY_VISIBILITY_DETAILS);
    EXPECT_NE(details.state_reason().find("Failed to open output file"),
              std::string::npos);
    EXPECT_EQ(details.state_reason().find("top-secret-pw"), std::string::npos);
    EXPECT_EQ(details.state_reason().find("containerd.sock"),
              std::string::npos);
    ASSERT_EQ(details.step_info_list_size(), 1);
    EXPECT_NE(details.step_info_list(0).state_reason().find("private/img:v1"),
              std::string::npos);
    EXPECT_EQ(details.step_info_list(0).state_reason().find("secret-token"),
              std::string::npos);
  }

  // Non-owner, unauthenticated, and public_queue callers get empty
  // state_reason.
  for (const auto& [caller, public_queue] :
       std::vector<std::pair<std::optional<uint32_t>, bool>>{
           {1002U, false},
           {std::nullopt, false},
           {1001U, true}}) {
    const auto view = ProjectJobForQuery(source, caller, false, public_queue);
    EXPECT_EQ(view.query_visibility(), QUERY_VISIBILITY_PUBLIC);
    EXPECT_TRUE(view.state_reason().empty());
    ASSERT_EQ(view.step_info_list_size(), 1);
    EXPECT_TRUE(view.step_info_list(0).state_reason().empty());
  }

  // Completed jobs/steps never expose a stale state_reason even to owner.
  source.set_status(crane::grpc::Completed);
  source.mutable_step_info_list(0)->set_status(crane::grpc::Completed);
  const auto completed = ProjectJobForQuery(source, 1001U, false);
  EXPECT_TRUE(completed.state_reason().empty());
  EXPECT_TRUE(completed.step_info_list(0).state_reason().empty());
}

class DbClientStateReasonTest : public ::testing::Test {
 protected:
  static MongodbClient MakeCodecClient() {
    return MongodbClient(MongodbClient::DocumentCodecOnlyTag{});
  }
  static bsoncxx::builder::basic::document JobToDoc(MongodbClient& client,
                                                    JobInCtld* job) {
    return client.JobInCtldToDocument_(job);
  }
  static bsoncxx::builder::basic::document EmbeddedJobToDoc(
      MongodbClient& client, const crane::grpc::JobInEmbeddedDb& job) {
    return client.JobInEmbeddedDbToDocument_(job);
  }
  static void DocToJobInfo(MongodbClient& client,
                           const bsoncxx::document::view& view,
                           crane::grpc::JobInfo* info) {
    client.ViewToJobInfo_(view, info);
  }
  static bsoncxx::builder::basic::document StepToDoc(MongodbClient& client,
                                                     StepInCtld* step) {
    return client.StepInCtldToDocument_(step);
  }
  static bsoncxx::builder::basic::document EmbeddedStepToDoc(
      MongodbClient& client, const crane::grpc::StepInEmbeddedDb& step) {
    return client.StepInEmbeddedDbToDocument_(step);
  }
  static void DocToStepInfo(MongodbClient& client,
                            const bsoncxx::document::view& view,
                            crane::grpc::StepInfo* info) {
    client.ViewToStepInfo_(view, info);
  }
};

TEST_F(DbClientStateReasonTest, RoundTripsStateReasonAndSupportsLegacyDocs) {
  auto client = MakeCodecClient();

  const std::string failure_reason =
      "Failed to open output file '/home/alice/missing/job.out': No such file "
      "or directory";

  // 1. JobInCtld -> BSON -> JobInfo preserves state_reason on Failed jobs.
  JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(901);
  job.SetJobDbId(901);
  job.SetUsername("alice");
  job.name = "startup-fail";
  job.account = "acct1";
  job.partition_id = "CPU";
  job.qos = "normal";
  job.uid = 1001;
  job.gid = 1001;
  job.cwd = "/home/alice";
  job.cmd_line = "cbatch job.sh";
  job.submit_hostname = "login1";
  job.nodes_alloc = 1;
  job.ntasks = 1;
  job.allocated_craneds_regex = "crnd1";
  job.SetCranedIds({"crnd1"});
  job.executing_craned_ids = {"crnd1"};
  job.time_limit = absl::Minutes(5);
  job.SetSubmitTimeByUnixSecond(1'700'000'000);
  job.SetStartTimeByUnixSecond(1'700'000'001);
  job.SetEndTimeByUnixSecond(1'700'000'002);
  job.SetStatus(crane::grpc::JobStatus::Failed);
  job.SetExitCode(ExitCode::EC_SPAWN_FAILED);
  job.SetStateReason(failure_reason);

  auto failed_doc = JobToDoc(client, &job);
  crane::grpc::JobInfo restored_failed;
  DocToJobInfo(client, failed_doc.view(), &restored_failed);
  EXPECT_EQ(restored_failed.status(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(restored_failed.exit_code(), ExitCode::EC_SPAWN_FAILED);
  EXPECT_EQ(restored_failed.state_reason(), failure_reason);

  // 2. JobInEmbeddedDb -> BSON -> JobInfo preserves state_reason too.
  crane::grpc::JobInEmbeddedDb embedded_job;
  *embedded_job.mutable_job_to_ctld() = job.JobToCtld();
  embedded_job.mutable_job_to_ctld()->set_type(crane::grpc::Batch);
  embedded_job.mutable_job_to_ctld()->set_name("startup-fail");
  embedded_job.mutable_job_to_ctld()->set_account("acct1");
  embedded_job.mutable_job_to_ctld()->set_partition_name("CPU");
  embedded_job.mutable_job_to_ctld()->set_qos("normal");
  embedded_job.mutable_job_to_ctld()->set_cwd("/home/alice");
  embedded_job.mutable_job_to_ctld()->set_ntasks(1);
  *embedded_job.mutable_runtime_attr() = job.RuntimeAttr();
  auto embedded_doc = EmbeddedJobToDoc(client, embedded_job);
  crane::grpc::JobInfo restored_embedded;
  DocToJobInfo(client, embedded_doc.view(), &restored_embedded);
  EXPECT_EQ(restored_embedded.state_reason(), failure_reason);

  // 3. Completed job clears state_reason on write & read.
  job.SetStatus(crane::grpc::JobStatus::Completed);
  job.SetExitCode(0U);
  auto completed_doc = JobToDoc(client, &job);
  crane::grpc::JobInfo restored_completed;
  DocToJobInfo(client, completed_doc.view(), &restored_completed);
  EXPECT_TRUE(restored_completed.state_reason().empty());

  // 4. Legacy MongoDB job doc without "state_reason" decodes cleanly.
  bsoncxx::builder::basic::document legacy_job_doc;
  for (auto&& elem : failed_doc.view()) {
    if (elem.key() == "state_reason") continue;
    legacy_job_doc.append(
        bsoncxx::builder::basic::kvp(elem.key(), elem.get_value()));
  }
  crane::grpc::JobInfo restored_legacy_job;
  DocToJobInfo(client, legacy_job_doc.view(), &restored_legacy_job);
  EXPECT_EQ(restored_legacy_job.status(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(restored_legacy_job.exit_code(), ExitCode::EC_SPAWN_FAILED);
  EXPECT_TRUE(restored_legacy_job.state_reason().empty());

  // 5. StepInCtld -> BSON -> StepInfo preserves state_reason and handles legacy
  // step docs without "state_reason".
  CommonStepInCtld step;
  step.job = &job;
  step.job_id = 901;
  step.type = crane::grpc::Container;
  step.name = "ctr-step";
  step.uid = 1001;
  step.gids = {1001};
  step.ntasks = 1;
  step.time_limit = absl::Minutes(5);
  step.SetStepId(1);
  step.SetStepType(crane::grpc::PRIMARY);
  step.SetCranedIds({"crnd1"});
  step.SetExecutionNodes({"crnd1"});
  step.SetSubmitTime(absl::FromUnixSeconds(1'700'000'000));
  step.SetStartTime(absl::FromUnixSeconds(1'700'000'001));
  step.SetEndTime(absl::FromUnixSeconds(1'700'000'002));
  step.SetStatus(crane::grpc::JobStatus::Failed);
  step.SetExitCode(ExitCode::EC_FILE_NOT_FOUND);
  step.SetStateReason(
      "Failed to pull container image 'missing:v1': image or tag not found");

  auto step_doc = StepToDoc(client, &step);
  crane::grpc::StepInfo restored_step;
  DocToStepInfo(client, step_doc.view(), &restored_step);
  EXPECT_EQ(
      restored_step.state_reason(),
      "Failed to pull container image 'missing:v1': image or tag not found");

  bsoncxx::builder::basic::document legacy_step_doc;
  for (auto&& elem : step_doc.view()) {
    if (elem.key() == "state_reason") continue;
    legacy_step_doc.append(
        bsoncxx::builder::basic::kvp(elem.key(), elem.get_value()));
  }
  crane::grpc::StepInfo restored_legacy_step;
  DocToStepInfo(client, legacy_step_doc.view(), &restored_legacy_step);
  EXPECT_EQ(restored_legacy_step.status(), crane::grpc::JobStatus::Failed);
  EXPECT_TRUE(restored_legacy_step.state_reason().empty());

  // 6. StepInEmbeddedDb -> BSON -> StepInfo preserves state_reason on Failed
  //    steps and clears it on Completed steps.
  crane::grpc::StepInEmbeddedDb embedded_step;
  *embedded_step.mutable_step_to_ctld() = step.StepToCtld();
  embedded_step.mutable_step_to_ctld()->set_job_id(901);
  embedded_step.mutable_step_to_ctld()->set_type(crane::grpc::Container);
  embedded_step.mutable_step_to_ctld()->set_name("ctr-step");
  embedded_step.mutable_step_to_ctld()->set_uid(1001);
  embedded_step.mutable_step_to_ctld()->add_gids(1001);
  embedded_step.mutable_step_to_ctld()->set_node_num(1);
  embedded_step.mutable_step_to_ctld()->set_ntasks(1);
  embedded_step.mutable_step_to_ctld()->set_cwd("/home/alice");
  *embedded_step.mutable_runtime_attr() = step.RuntimeAttr();
  auto embedded_step_doc = EmbeddedStepToDoc(client, embedded_step);
  crane::grpc::StepInfo restored_embedded_step;
  DocToStepInfo(client, embedded_step_doc.view(), &restored_embedded_step);
  EXPECT_EQ(restored_embedded_step.status(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(
      restored_embedded_step.state_reason(),
      "Failed to pull container image 'missing:v1': image or tag not found");

  embedded_step.mutable_runtime_attr()->set_status(
      crane::grpc::JobStatus::Completed);
  auto completed_embedded_step_doc = EmbeddedStepToDoc(client, embedded_step);
  crane::grpc::StepInfo restored_completed_embedded_step;
  DocToStepInfo(client, completed_embedded_step_doc.view(),
                &restored_completed_embedded_step);
  EXPECT_TRUE(restored_completed_embedded_step.state_reason().empty());
}

namespace {

TlsCertificates MakeSelfSignedTestCert(const std::string& cn,
                                       const std::string& san_dns) {
  std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> pkey(EVP_RSA_gen(2048),
                                                           &EVP_PKEY_free);
  EXPECT_NE(pkey, nullptr);
  std::unique_ptr<X509, decltype(&X509_free)> cert(X509_new(), &X509_free);
  EXPECT_NE(cert, nullptr);
  X509_set_version(cert.get(), 2);
  ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1);
  X509_gmtime_adj(X509_get_notBefore(cert.get()), -60);
  X509_gmtime_adj(X509_get_notAfter(cert.get()), 3600);
  X509_set_pubkey(cert.get(), pkey.get());

  X509_NAME* name = X509_get_subject_name(cert.get());
  X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC,
                             reinterpret_cast<const unsigned char*>(cn.c_str()),
                             -1, -1, 0);
  X509_set_issuer_name(cert.get(), name);

  X509V3_CTX v3_ctx;
  X509V3_set_ctx_nodb(&v3_ctx);
  X509V3_set_ctx(&v3_ctx, cert.get(), cert.get(), nullptr, nullptr, 0);
  auto add_ext = [&](int nid, const char* val) {
    std::unique_ptr<X509_EXTENSION, decltype(&X509_EXTENSION_free)> ext(
        X509V3_EXT_conf_nid(nullptr, &v3_ctx, nid, val), &X509_EXTENSION_free);
    EXPECT_NE(ext, nullptr);
    X509_add_ext(cert.get(), ext.get(), -1);
  };
  add_ext(NID_basic_constraints, "CA:TRUE");
  const std::string san = "DNS:" + san_dns + ",IP:127.0.0.1";
  add_ext(NID_subject_alt_name, san.c_str());

  EXPECT_GT(X509_sign(cert.get(), pkey.get(), EVP_sha256()), 0);

  auto bio_to_string = [](BIO* bio) {
    char* data = nullptr;
    const long len = BIO_get_mem_data(bio, &data);
    return std::string(data, static_cast<size_t>(len));
  };
  std::unique_ptr<BIO, decltype(&BIO_free)> cert_bio(BIO_new(BIO_s_mem()),
                                                     &BIO_free);
  std::unique_ptr<BIO, decltype(&BIO_free)> key_bio(BIO_new(BIO_s_mem()),
                                                    &BIO_free);
  EXPECT_EQ(PEM_write_bio_X509(cert_bio.get(), cert.get()), 1);
  EXPECT_EQ(PEM_write_bio_PrivateKey(key_bio.get(), pkey.get(), nullptr,
                                     nullptr, 0, nullptr, nullptr),
            1);
  return TlsCertificates{
      .CertContent = bio_to_string(cert_bio.get()),
      .KeyContent = bio_to_string(key_bio.get()),
  };
}

}  // namespace

TEST(InternalStepStatusChangeTrustTest,
     EnforcesMtlsAndValidatesAllowedNodeIdentity) {
  auto old_config = std::move(g_config);
  auto old_meta = std::move(g_meta_container);
  auto old_scheduler = std::move(g_job_scheduler);
  const auto old_ready = g_runtime_status.srv_ready.load();
  absl::Cleanup restore = [&] {
    g_runtime_status.srv_ready.store(old_ready);
    g_job_scheduler = std::move(old_scheduler);
    g_meta_container = std::move(old_meta);
    g_config = std::move(old_config);
  };

  g_config = Ctld::Config{};
  const TlsCertificates internal_cert =
      MakeSelfSignedTestCert("*.example.invalid", "localhost");
  const TlsCertificates other_cert =
      MakeSelfSignedTestCert("1001.example.invalid", "localhost");
  EXPECT_TRUE(util::CertificatesMatch(internal_cert.CertContent,
                                      internal_cert.CertContent));
  EXPECT_FALSE(util::CertificatesMatch(internal_cert.CertContent,
                                       other_cert.CertContent));

  g_config.ListenConf.TlsConfig.Enabled = true;
  g_config.ListenConf.TlsConfig.DomainSuffix = "example.invalid";
  g_config.ListenConf.TlsConfig.InternalCerts = internal_cert;
  g_config.ListenConf.TlsConfig.CaContent = internal_cert.CertContent;

  auto node_conf = std::make_shared<Ctld::Config::Node>();
  node_conf->node_hostname = "crnd1";
  node_conf->cpu = 4;
  node_conf->memory_bytes = 8192;
  g_config.Nodes.emplace("crnd1", node_conf);
  g_config.NodeOrder.push_back("crnd1");
  g_config.CranedIdByAlias.emplace("crnd1", "crnd1");
  g_config.Partitions["batch"].nodes.emplace("crnd1");
  g_config.PartitionOrder = {"batch"};
  g_config.DefaultPartition = "batch";

  g_job_scheduler = std::make_unique<Ctld::JobScheduler>();
  g_meta_container = std::make_unique<Ctld::CranedMetaContainer>();
  g_meta_container->InitFromConfig(g_config);
  g_runtime_status.srv_ready.store(true);

  Ctld::CtldServer controller;
  Ctld::CtldForInternalServiceImpl service(&controller);
  grpc::ServerBuilder builder;
  int port = 0;
  ServerBuilderAddTcpTlsListeningRandomPort(&builder, "127.0.0.1",
                                            internal_cert, &port);
  builder.RegisterService(&service);
  auto server = builder.BuildAndStart();
  ASSERT_NE(server, nullptr);
  absl::Cleanup shutdown_server = [&] {
    server->Shutdown();
    server->Wait();
  };

  grpc::ChannelArguments args;
  SetTlsTargetNameOverride(&args, "localhost");
  auto channel = CreateTcpTlsCustomChannelByIp(
      "127.0.0.1", std::to_string(port), internal_cert, args);
  auto stub = crane::grpc::CraneCtldForInternal::NewStub(channel);

  // Authorized internal daemon reporting for an allowed node succeeds.
  {
    grpc::ClientContext ctx;
    crane::grpc::StepStatusChangeRequest req;
    req.set_job_id(100);
    req.set_step_id(0);
    req.set_craned_id("crnd1");
    req.set_new_status(crane::grpc::JobStatus::Failed);
    req.set_exit_code(324);
    req.set_reason(
        "Failed to open output file '/tmp/missing/out': No such file");
    crane::grpc::StepStatusChangeReply reply;
    const auto status = stub->StepStatusChange(&ctx, req, &reply);
    EXPECT_TRUE(status.ok()) << status.error_message();
    EXPECT_TRUE(reply.ok());
  }

  // Unknown node identifier is rejected.
  {
    grpc::ClientContext ctx;
    crane::grpc::StepStatusChangeRequest req;
    req.set_job_id(100);
    req.set_step_id(0);
    req.set_craned_id("unregistered-node");
    req.set_new_status(crane::grpc::JobStatus::Failed);
    crane::grpc::StepStatusChangeReply reply;
    const auto status = stub->StepStatusChange(&ctx, req, &reply);
    EXPECT_EQ(status.error_code(), grpc::StatusCode::PERMISSION_DENIED);
    EXPECT_FALSE(reply.ok());
  }

  // Internal prolog sentinel cannot be submitted over RPC.
  {
    grpc::ClientContext ctx;
    crane::grpc::StepStatusChangeRequest req;
    req.set_job_id(100);
    req.set_step_id(0);
    req.set_craned_id(kCtldPrologInternalNodeIndex);
    req.set_new_status(crane::grpc::JobStatus::Failed);
    crane::grpc::StepStatusChangeReply reply;
    const auto status = stub->StepStatusChange(&ctx, req, &reply);
    EXPECT_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
    EXPECT_FALSE(reply.ok());
  }

  // Missing TLS auth context is rejected when TLS is enabled.
  {
    grpc::ServerContext empty_ctx;
    EXPECT_TRUE(Ctld::CtldForInternalServiceImpl::CheckInternalPeerAllowed_(
                    &empty_ctx, "crnd1")
                    .has_value());
  }
}

}  // namespace Ctld
