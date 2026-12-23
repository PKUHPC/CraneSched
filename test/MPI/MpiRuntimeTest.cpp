/**
 * Copyright (c) 2026 Peking University and Peking University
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
#include <link.h>
#include <spdlog/sinks/ringbuffer_sink.h>
#include <spdlog/spdlog.h>
#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

#include "EndpointRendezvous.h"
#include "Runtime.h"

namespace {

TEST(MpiEnvironmentTest, ReplacesRuntimeIdentityAndPreservesModuleSettings) {
  std::unordered_map<std::string, std::string> environment{
      {"PMI_FD", "old-fd"},
      {"PMI_RANK", "old-rank"},
      {"PMI_ID", "old-id"},
      {"CRANE_PMI_LOCAL_RANKS", "0,1"},
      {"PMI_FANOUT", "64"},
      {"PMIX_NAMESPACE", "old-namespace"},
      {"PMIX_SERVER_URI21", "old-uri"},
      {"PMIX_MCA_gds", "hash"},
      {"I_MPI_PMI2", "1"},
      {"OMPI_MCA_ess", "pmi"}};
  mpi::LaunchInfo launch;
  launch.env = {{"PMI_FD", "new-fd"},
                {"PMI_RANK", "2"},
                {"PMI_SIZE", "4"},
                {"PMI_JOBID", "42.3"}};

  mpi::MergeLaunchEnvironment(environment, launch);

  EXPECT_EQ(environment.at("PMI_FD"), "new-fd");
  EXPECT_EQ(environment.at("PMI_RANK"), "2");
  EXPECT_EQ(environment.at("PMI_SIZE"), "4");
  EXPECT_EQ(environment.at("PMI_JOBID"), "42.3");
  EXPECT_EQ(environment.at("PMI_FANOUT"), "64");
  EXPECT_EQ(environment.at("PMIX_MCA_gds"), "hash");
  EXPECT_EQ(environment.at("I_MPI_PMI2"), "1");
  EXPECT_EQ(environment.at("OMPI_MCA_ess"), "pmi");
  EXPECT_FALSE(environment.contains("PMIX_NAMESPACE"));
  EXPECT_FALSE(environment.contains("PMIX_SERVER_URI21"));
  EXPECT_FALSE(environment.contains("PMI_ID"));
  EXPECT_FALSE(environment.contains("CRANE_PMI_LOCAL_RANKS"));
}

TEST(MpiEnvironmentTest, DoesNotInventVendorSelectors) {
  std::unordered_map<std::string, std::string> environment;
  mpi::LaunchInfo launch;
  launch.env = {{"PMI_FD", "7"}};

  mpi::MergeLaunchEnvironment(environment, launch);

  EXPECT_FALSE(environment.contains("I_MPI_PMI2"));
  EXPECT_FALSE(environment.contains("OMPI_MCA_ess"));
}

using namespace crane::grpc::mpi;
BroadcastMpiEndpointRequest Report(Protocol protocol, const std::string& node,
                                   const std::string& address) {
  BroadcastMpiEndpointRequest request;
  request.set_job_id(42);
  request.set_step_id(3);
  request.set_protocol(protocol);
  request.add_craned_ids("node0");
  request.add_craned_ids("node1");
  request.mutable_endpoint()->set_craned_id(node);
  request.mutable_endpoint()->set_address(address);
  return request;
}
TEST(MpiEndpoints, CompletesOnlyAfterEveryAllocatedNodeAndKeepsOrder) {
  mpi::EndpointRendezvous rendezvous(42, 3, PROTOCOL_PMI, {"node0", "node1"});
  auto first = rendezvous.Accept(Report(PROTOCOL_PMI, "node1", "1234"));
  ASSERT_TRUE(first);
  EXPECT_FALSE(*first);
  auto second = rendezvous.Accept(Report(PROTOCOL_PMI, "node0", "5678"));
  ASSERT_TRUE(second);
  ASSERT_TRUE(*second);
  EXPECT_EQ((**second).endpoints(0).craned_id(), "node0");
  EXPECT_EQ((**second).endpoints(1).address(), "1234");
}
TEST(MpiEndpoints, AcceptsIdenticalRetriesAndRejectsConflictingAnnouncements) {
  mpi::EndpointRendezvous rendezvous(42, 3, PROTOCOL_PMI, {"node0", "node1"});
  auto request = Report(PROTOCOL_PMI, "node0", "1234");
  ASSERT_TRUE(rendezvous.Accept(request));
  EXPECT_TRUE(rendezvous.Accept(request));
  request.mutable_endpoint()->set_address("5678");
  EXPECT_FALSE(rendezvous.Accept(request));
  auto completed = rendezvous.Accept(Report(PROTOCOL_PMI, "node1", "1111"));
  ASSERT_TRUE(completed && *completed);
  EXPECT_EQ((**completed).endpoints(0).address(), "1234");
}
TEST(MpiEndpoints, RejectsWrongStepProtocolAndMembersWithoutRecordingThem) {
  mpi::EndpointRendezvous rendezvous(42, 3, PROTOCOL_PMI, {"node0", "node1"});
  auto request = Report(PROTOCOL_PMIX, "node0", "1234");
  EXPECT_FALSE(rendezvous.Accept(request));
  request.set_protocol(PROTOCOL_PMI);
  request.set_step_id(4);
  EXPECT_FALSE(rendezvous.Accept(request));
  request.set_step_id(3);
  request.set_job_id(43);
  EXPECT_FALSE(rendezvous.Accept(request));
  request.set_job_id(42);
  request.mutable_endpoint()->set_craned_id("outsider");
  EXPECT_FALSE(rendezvous.Accept(request));
  request.mutable_endpoint()->set_craned_id("node0");
  request.set_craned_ids(1, "node0");
  EXPECT_FALSE(rendezvous.Accept(request));
  auto valid = rendezvous.Accept(Report(PROTOCOL_PMI, "node1", "1234"));
  ASSERT_TRUE(valid);
  EXPECT_FALSE(*valid);
}
TEST(MpiEndpoints, RejectsMalformedPmiPorts) {
  mpi::EndpointRendezvous rendezvous(42, 3, PROTOCOL_PMI, {"node0", "node1"});
  for (const std::string port : {"", "0", "65536", "-1", "1x", "1\n"})
    EXPECT_FALSE(rendezvous.Accept(Report(PROTOCOL_PMI, "node0", port)));
}
TEST(MpiEndpoints, PreservesOpaqueUcxBytes) {
  mpi::EndpointRendezvous rendezvous(42, 3, PROTOCOL_PMIX, {"node0", "node1"});
  const std::string address("\0\xff\x80tcp", 6);
  ASSERT_TRUE(rendezvous.Accept(Report(PROTOCOL_PMIX, "node0", address)));
  auto completed = rendezvous.Accept(Report(PROTOCOL_PMIX, "node1", address));
  ASSERT_TRUE(completed && *completed);
  std::string serialized = (**completed).SerializeAsString();
  ReceiveMpiEndpointsRequest decoded;
  ASSERT_TRUE(decoded.ParseFromString(serialized));
  EXPECT_EQ(decoded.endpoints(0).address(), address);
}

#ifdef HAVE_PMIX
bool HasLoadedSharedObject(std::string_view needle) {
  struct SearchCtx {
    std::string_view needle;
    bool found{false};
  } ctx{needle, false};

  ::dl_iterate_phdr(
      [](struct dl_phdr_info* info, size_t /*size*/, void* data) -> int {
        auto* search = static_cast<SearchCtx*>(data);
        if (info->dlpi_name != nullptr &&
            std::string_view(info->dlpi_name).find(search->needle) !=
                std::string_view::npos) {
          search->found = true;
          return 1;
        }
        return 0;
      },
      &ctx);
  return ctx.found;
}

class ScopedEnvVar {
 public:
  ScopedEnvVar(std::string name, std::optional<std::string> value)
      : name_(std::move(name)) {
    if (const char* old = std::getenv(name_.c_str())) {
      had_old_ = true;
      old_val_ = old;
    }
    if (value.has_value()) {
      ::setenv(name_.c_str(), value->c_str(), 1);
    } else {
      ::unsetenv(name_.c_str());
    }
  }

  ~ScopedEnvVar() {
    if (had_old_) {
      ::setenv(name_.c_str(), old_val_.c_str(), 1);
    } else {
      ::unsetenv(name_.c_str());
    }
  }

 private:
  std::string name_;
  bool had_old_{false};
  std::string old_val_;
};

TEST(PmixPluginLoaderTest, LazyLoadErrorHandlingAndLogForwarding) {
  // 1. Before requesting --mpi=pmix (and even after creating a PMI-2 runtime),
  // neither libcrane_mpi_pmix.so nor libpmix.so may be loaded in the process.
  EXPECT_FALSE(HasLoadedSharedObject("libcrane_mpi_pmix"));
  EXPECT_FALSE(HasLoadedSharedObject("libpmix"));

#  ifdef HAVE_PMI2
  {
    auto pmi2_runtime = mpi::CreateRuntime("pmi2");
    ASSERT_NE(pmi2_runtime, nullptr);
  }
  EXPECT_FALSE(HasLoadedSharedObject("libcrane_mpi_pmix"));
  EXPECT_FALSE(HasLoadedSharedObject("libpmix"));
#  endif

  // 2. Missing plugin path fails cleanly without crashing or loading libpmix.
  {
    ScopedEnvVar bad_path("CRANE_PMIX_PLUGIN_PATH",
                          "/nonexistent/crane/libcrane_mpi_pmix.so");
    EXPECT_EQ(mpi::CreateRuntime("pmix"), nullptr);
    EXPECT_FALSE(HasLoadedSharedObject("libcrane_mpi_pmix"));
    EXPECT_FALSE(HasLoadedSharedObject("libpmix"));
  }

  // 3. Invalid non-ELF file fails cleanly without crashing.
  {
    const auto tmp_bad =
        std::filesystem::temp_directory_path() /
        ("crane_bad_pmix_plugin_" + std::to_string(::getpid()) + ".so");
    struct TempCleanup {
      std::filesystem::path path;
      ~TempCleanup() {
        std::error_code ec;
        std::filesystem::remove(path, ec);
      }
    } cleanup{tmp_bad};
    {
      std::ofstream out(tmp_bad);
      out << "not-an-elf-shared-library";
    }
    ScopedEnvVar bad_elf("CRANE_PMIX_PLUGIN_PATH", tmp_bad.string());
    EXPECT_EQ(mpi::CreateRuntime("pmix"), nullptr);
  }

  // 4. On-demand load of the built plugin loads libcrane_mpi_pmix.so and
  // forwards plugin logs to the host spdlog logger.
  {
    ScopedEnvVar plugin_override("CRANE_PMIX_PLUGIN_PATH",
                                 CRANE_PMIX_PLUGIN_FILE);
    auto runtime = mpi::CreateRuntime("pmix");
    ASSERT_NE(runtime, nullptr);
    EXPECT_TRUE(HasLoadedSharedObject("libcrane_mpi_pmix"));
    EXPECT_TRUE(HasLoadedSharedObject("libpmix"));
    EXPECT_FALSE(runtime->Failed());

    // Install capture logger after CreateRuntime so only plugin-emitted logs
    // (never host loader logs) can satisfy the assertion.
    auto orig_logger = spdlog::default_logger();
    struct LoggerGuard {
      std::shared_ptr<spdlog::logger> orig;
      ~LoggerGuard() { spdlog::set_default_logger(orig); }
    } logger_guard{orig_logger};

    auto sink = std::make_shared<spdlog::sinks::ringbuffer_sink_mt>(32);
    auto test_logger = std::make_shared<spdlog::logger>("mpi_test_host", sink);
    test_logger->set_level(spdlog::level::trace);
    spdlog::set_default_logger(test_logger);

    // Invoke Init with an empty GID list to verify C ABI
    // serialization/deserialization and plugin -> host log forwarding.
    mpi::Config cfg;
    cfg.CranedIdOfThisNode = "node-missing";
    crane::grpc::StepToD empty_step;
    empty_step.set_job_id(99);
    empty_step.set_step_id(1);
    EXPECT_FALSE(runtime->Init(cfg, empty_step));

    const auto logs = sink->last_formatted();
    bool saw_plugin_error = false;
    for (const auto& line : logs) {
      if (line.find("GID list is empty, cannot initialize PMIx.") !=
          std::string::npos) {
        saw_plugin_error = true;
        break;
      }
    }
    EXPECT_TRUE(saw_plugin_error);

    runtime.reset();
  }
}
#endif  // HAVE_PMIX

}  // namespace
