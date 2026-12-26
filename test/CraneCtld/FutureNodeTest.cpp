// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <gtest/gtest.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include "CtldPublicDefs.h"
#include "Node/CranedMetaContainer.h"
#include "RpcService/CranedKeeper.h"

namespace {

constexpr uint64_t kGiB = 1024ULL * 1024 * 1024;

// One static node whose NodeName, NodeHostname and NodeAddr all differ, and
// the configured FUTURE nodes f1, f2 (4 CPUs) and f3 (8 CPUs, bigmem).
class FutureNodeTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    // Node lifecycle changes only take the keeper's lifecycle lock here.
    g_config.CraneCtldDebugLevel = "off";
    g_craned_keeper = std::make_unique<Ctld::CranedKeeper>(0);
  }
  static void TearDownTestSuite() {
    g_craned_keeper.reset();
    spdlog::drop("conn");
    g_runtime_status.conn_logger.reset();
  }

  void SetUp() override {
    original_config_ = std::move(g_config);
    g_config = Ctld::Config{};
    db_dir_ = std::filesystem::temp_directory_path() /
              fmt::format("crane_future_node_test_{}", getpid());
    std::filesystem::create_directories(db_dir_);
    g_config.CraneCtldDbPath = db_dir_ / "cranectld.db";

    AddConfiguredNode("s1", 4, false);
    g_config.Nodes.at("s1")->node_hostname = "s1-host";
    g_config.Nodes.at("s1")->node_addr = "10.0.0.1";
    AddConfiguredNode("f1", 4, true);
    AddConfiguredNode("f2", 4, true);
    AddConfiguredNode("f3", 8, true);
    g_config.Nodes.at("f3")->features = {"bigmem"};
    g_config.PartitionOrder = {"batch"};
    RestartCtld();
  }

  void TearDown() override {
    g_meta_container.reset();
    std::filesystem::remove_all(db_dir_);
    g_config = std::move(original_config_);
  }

  static void AddConfiguredNode(const std::string& name, uint32_t cpu,
                                bool future) {
    auto node = std::make_shared<Ctld::Config::Node>();
    node->node_hostname = name;
    node->node_addr = name;
    node->cpu = cpu;
    node->memory_bytes = 8 * kGiB;
    node->node_topo_info.sockets = 2;
    node->flags[Ctld::NodeFlags::Future] = future;
    g_config.Nodes.emplace(name, std::move(node));
    g_config.NodeOrder.emplace_back(name);
    g_config.Partitions["batch"].nodes.emplace(name);
  }

  // Aliases of mapped FUTURE nodes are rebuilt from the persisted node state.
  static void RestartCtld() {
    g_config.CranedIdByAlias = {{"s1-host", "s1"}};
    for (const auto& name : g_config.NodeOrder)
      g_config.CranedIdByAlias.emplace(name, name);
    g_meta_container = std::make_unique<Ctld::CranedMetaContainer>();
    g_meta_container->InitFromConfig(g_config);
  }

  static std::expected<CranedId, std::string> Match(
      const std::string& hostname, const std::string& addr, uint32_t cpu = 4,
      const std::string& feature = "") {
    crane::grpc::FutureNodeCandidate machine;
    machine.set_hostname(hostname);
    machine.set_cpu(cpu);
    machine.set_memory_bytes(8 * kGiB);
    machine.set_feature(feature);
    return g_meta_container->MatchFutureNode(machine, addr);
  }

  static crane::grpc::CranedInfo ReadNode(const std::string& name) {
    crane::grpc::QueryClusterInfoRequest request;
    request.set_include_nodes(true);
    request.add_filter_nodes(name);
    auto reply = g_meta_container->QueryClusterInfo(request);
    return reply.nodes_size() == 1 ? reply.nodes(0) : crane::grpc::CranedInfo{};
  }

  static crane::grpc::ModifyCranedStateReply ResetToFuture(
      const std::vector<std::string>& names) {
    crane::grpc::ModifyCranedStateRequest request;
    request.set_new_state(crane::grpc::CRANE_RESET_TO_FUTURE);
    for (const auto& name : names) request.add_craned_ids(name);
    return g_meta_container->ChangeNodeState(request);
  }

  Ctld::Config original_config_;
  std::filesystem::path db_dir_;
};

TEST_F(FutureNodeTest, MachineIsMatchedByResourcesFeatureAndHostname) {
  EXPECT_EQ(ReadNode("f1").resource_state(), crane::grpc::CRANE_FUTURE);
  EXPECT_FALSE(Match("small", "10.0.1.9", 2));
  EXPECT_FALSE(Match("gpu01", "10.0.1.9", 8, "gpu"));
  // The feature is matched case-insensitively and outranks the name order.
  EXPECT_EQ(Match("big01", "10.0.1.3", 8, "BigMem"), "f3");
  // A hostname that is a FUTURE NodeName can only be mapped to that node,
  // even if another matching node sorts first.
  EXPECT_EQ(Match("f2", "10.0.1.2"), "f2");
  EXPECT_EQ(Match("worker01", "10.0.1.1"), "f1");
  EXPECT_FALSE(Match("worker02", "10.0.1.4"));

  // The runtime hostname becomes an alias of the logical node.
  auto node = ReadNode("worker01");
  EXPECT_EQ(node.hostname(), "f1");
  EXPECT_EQ(node.node_hostname(), "worker01");
  EXPECT_EQ(node.node_addr(), "10.0.1.1");
  EXPECT_NE(node.resource_state(), crane::grpc::CRANE_FUTURE);

  // A restarted craned keeps its node; only the address is refreshed.
  EXPECT_EQ(Match("worker01", "10.0.1.5"), "f1");
  EXPECT_EQ(ReadNode("f1").node_addr(), "10.0.1.5");
  EXPECT_FALSE(Match("worker01", "10.0.1.5", 2));
}

TEST_F(FutureNodeTest, MappingPrefersTheClosestNodeWithoutFeatures) {
  crane::grpc::CreateNodesRequest request;
  for (const auto* name : {"d10", "d2"}) {
    auto* definition = request.add_nodes();
    definition->set_name(name);
    definition->set_cpu(6);
    definition->set_memory_bytes(8 * kGiB);
    definition->set_sockets(2);
    definition->add_partitions("batch");
  }
  ASSERT_EQ(g_meta_container->CreateNodes(request).created_nodes_size(), 2);

  // f3 fits the machine best, but its feature was not requested. Among the
  // others, the larger nodes win and their names are in natural order.
  EXPECT_EQ(Match("worker01", "10.0.1.1", 8), "d2");
  EXPECT_EQ(Match("worker02", "10.0.1.2", 8), "d10");
  EXPECT_EQ(Match("worker03", "10.0.1.3", 8), "f1");
  EXPECT_EQ(Match("worker04", "10.0.1.4", 8), "f2");
  EXPECT_EQ(Match("worker05", "10.0.1.5", 8), "f3");
}

TEST_F(FutureNodeTest, MappedMachineKeepsItsNodeAfterRenameOrFeatureChange) {
  ASSERT_EQ(Match("big01", "10.0.1.3", 8, "bigmem"), "f3");
  // A renamed machine is recognized by its address.
  EXPECT_EQ(Match("renamed01", "10.0.1.3", 8, "bigmem"), "f3");
  EXPECT_EQ(ReadNode("f3").node_hostname(), "renamed01");
  EXPECT_EQ(Ctld::ResolveCranedIdAlias("big01"), "big01");
  EXPECT_EQ(Ctld::ResolveCranedIdAlias("renamed01"), "f3");
  // The feature only selects a node for the first mapping.
  EXPECT_EQ(Match("renamed01", "10.0.1.3", 8, "gpu"), "f3");

  const auto reply = ResetToFuture({"f1"});
  ASSERT_EQ(reply.not_modified_reasons_size(), 1);
  EXPECT_EQ(reply.not_modified_reasons(0), "Node is not mapped to a machine.");
}

TEST_F(FutureNodeTest, StepCarriesEndpointsOfStaticAndFutureNodes) {
  ASSERT_EQ(Match("worker01", "10.0.1.1"), "f1");
  const std::vector<CranedId> craned_ids{"s1", "f1"};
  Ctld::JobInCtld job;
  job.SetJobId(1);
  job.type = crane::grpc::Batch;
  job.SetCranedIds(std::vector<CranedId>{craned_ids});
  job.executing_craned_ids = {craned_ids.begin(), craned_ids.end()};
  ResourceV3 alloc_res;
  for (const auto& craned_id : craned_ids)
    alloc_res.AddResourceInNode(craned_id, ResourceInNodeV3{});
  job.SetAllocatedRes(std::move(alloc_res));

  // A FUTURE craned has no local node configuration, so the daemon step must
  // carry the endpoint of every allocated node.
  Ctld::DaemonStepInCtld daemon_step;
  daemon_step.InitFromJob(job);
  const auto step_to_d = daemon_step.GetStepToD("f1");
  ASSERT_EQ(step_to_d.node_endpoints_size(), 2);
  EXPECT_EQ(step_to_d.node_endpoints().at("s1").hostname(), "s1-host");
  EXPECT_EQ(step_to_d.node_endpoints().at("s1").addr(), "10.0.0.1");
  EXPECT_EQ(step_to_d.node_endpoints().at("f1").hostname(), "worker01");
  EXPECT_EQ(step_to_d.node_endpoints().at("f1").addr(), "10.0.1.1");
}

TEST_F(FutureNodeTest, ResetReleasesBindingForAnotherMachine) {
  ASSERT_EQ(Match("worker01", "10.0.1.1"), "f1");
  g_meta_container->CranedUp("f1", {});
  auto reply = ResetToFuture({"f1", "s1"});
  EXPECT_TRUE(reply.modified_nodes().empty());
  ASSERT_EQ(reply.not_modified_reasons_size(), 2);
  EXPECT_EQ(reply.not_modified_reasons(0),
            "Node is online. Stop its craned first.");
  EXPECT_EQ(reply.not_modified_reasons(1),
            "Only FUTURE nodes can have their machine binding reset.");

  g_meta_container->CranedDown("f1");
  reply = ResetToFuture({"f1"});
  ASSERT_EQ(reply.modified_nodes_size(), 1);
  EXPECT_EQ(ReadNode("f1").resource_state(), crane::grpc::CRANE_FUTURE);
  EXPECT_EQ(ReadNode("f1").node_hostname(), "f1");
  EXPECT_EQ(Ctld::ResolveCranedIdAlias("worker01"), "worker01");
  // The old machine no longer owns f1, so another one can take it.
  EXPECT_EQ(Match("worker02", "10.0.1.2"), "f1");
}

TEST_F(FutureNodeTest, CreatedNodesAndBindingsSurviveRestart) {
  crane::grpc::CreateNodesRequest request;
  auto add = [&](const std::string& name, uint32_t cpu,
                 const std::string& partition) {
    auto* definition = request.add_nodes();
    definition->set_name(name);
    definition->set_cpu(cpu);
    definition->set_memory_bytes(8 * kGiB);
    definition->set_sockets(2);
    definition->add_partitions(partition);
  };
  add("d1", 4, "batch");
  add("d1", 4, "batch");
  add("s1-host", 4, "batch");
  add("d2", 3, "batch");
  add("d3", 4, "missing");
  add("d4", kMaxNodeCpuCount + 1, "batch");
  add("d5", 4, "batch");
  request.mutable_nodes(6)->set_memory_bytes(kMaxNodeMemoryBytes + 1);
  const auto reply = g_meta_container->CreateNodes(request);
  ASSERT_EQ(reply.created_nodes_size(), 1);
  EXPECT_EQ(reply.created_nodes(0), "d1");
  EXPECT_EQ(
      std::vector<std::string>(reply.not_created_reasons().begin(),
                               reply.not_created_reasons().end()),
      (std::vector<std::string>{
          "Duplicate node name in request.",
          "Node name or alias already exists.",
          "Sockets must be positive and evenly divide CPUs.",
          "Unknown partition missing.", "CPU count exceeds the limit of 65536.",
          "Memory exceeds the limit of 10T."}));

  // Both a created node and a configured FUTURE node are mapped.
  ASSERT_EQ(Match("worker01", "10.0.1.1"), "d1");
  ASSERT_EQ(Match("worker02", "10.0.1.2"), "f1");
  RestartCtld();

  crane::grpc::QueryClusterInfoRequest query;
  query.set_include_partitions(true);
  const auto partition =
      g_meta_container->QueryClusterInfo(query).partitions(0);
  EXPECT_EQ(partition.total_nodes(), 5);
  EXPECT_EQ(partition.hostlist(), "d1,f[1-3],s1");
  EXPECT_EQ(ReadNode("worker01").hostname(), "d1");
  EXPECT_EQ(ReadNode("worker01").node_addr(), "10.0.1.1");
  EXPECT_EQ(ReadNode("worker02").hostname(), "f1");
  EXPECT_EQ(ReadNode("f2").resource_state(), crane::grpc::CRANE_FUTURE);
  // The restored binding is reused instead of claiming another node.
  EXPECT_EQ(Match("worker01", "10.0.1.1"), "d1");

  // A created node moved into YAML with the same definition keeps its
  // binding and is managed as a configured node from then on.
  AddConfiguredNode("d1", 4, true);
  RestartCtld();
  EXPECT_FALSE(ReadNode("d1").dynamic());
  EXPECT_EQ(ReadNode("worker01").hostname(), "d1");
}

TEST_F(FutureNodeTest, DrainedPoweredOffNodeStateSurvivesRestart) {
  // Never-registered static node starts unregistered.
  {
    const auto initial = ReadNode("s1");
    EXPECT_EQ(initial.resource_state(), crane::grpc::CRANE_DOWN);
    EXPECT_FALSE(initial.has_registered());
    EXPECT_EQ(initial.control_state(), crane::grpc::CRANE_NONE);
    EXPECT_TRUE(initial.state_reason().empty());
  }

  g_meta_container->CranedUp("s1", {});
  {
    crane::grpc::ModifyCranedStateRequest req;
    req.set_uid(1000);
    req.set_new_state(crane::grpc::CRANE_DRAIN);
    req.set_reason("power-saving");
    req.add_craned_ids("s1");
    const auto reply = g_meta_container->ChangeNodeState(req);
    ASSERT_EQ(reply.modified_nodes_size(), 1);
  }
  g_meta_container->CranedDown("s1");

  const auto before_restart = ReadNode("s1");
  ASSERT_EQ(before_restart.resource_state(), crane::grpc::CRANE_DOWN);
  ASSERT_FALSE(before_restart.responding());
  ASSERT_TRUE(before_restart.has_registered());
  ASSERT_EQ(before_restart.control_state(), crane::grpc::CRANE_DRAIN);
  ASSERT_EQ(before_restart.state_reason(), "power-saving");
  ASSERT_TRUE(before_restart.has_state_reason_uid());
  ASSERT_EQ(before_restart.state_reason_uid(), 1000U);
  ASSERT_GT(before_restart.state_reason_time().seconds(), 0);
  ASSERT_TRUE(before_restart.has_outage());
  ASSERT_GT(before_restart.outage().time().seconds(), 0);

  // Powered-off node does not reconnect after restart; state and reason must
  // still be restored so clients report drain* instead of unk* without reason.
  RestartCtld();

  const auto after_restart = ReadNode("s1");
  EXPECT_EQ(after_restart.resource_state(), crane::grpc::CRANE_DOWN);
  EXPECT_FALSE(after_restart.responding());
  EXPECT_TRUE(after_restart.has_registered());
  EXPECT_EQ(after_restart.control_state(), crane::grpc::CRANE_DRAIN);
  EXPECT_EQ(after_restart.state_reason(), "power-saving");
  ASSERT_TRUE(after_restart.has_state_reason_uid());
  EXPECT_EQ(after_restart.state_reason_uid(), 1000U);
  EXPECT_EQ(after_restart.state_reason_time().seconds(),
            before_restart.state_reason_time().seconds());
  ASSERT_TRUE(after_restart.has_outage());
  EXPECT_EQ(after_restart.outage().uid(), before_restart.outage().uid());
  EXPECT_EQ(after_restart.outage().time().seconds(),
            before_restart.outage().time().seconds());

  // Reconnecting after restart keeps the drain state, reason, and outage until
  // an explicit resume clears them.
  g_meta_container->CranedUp("s1", {});
  const auto reconnected = ReadNode("s1");
  EXPECT_EQ(reconnected.resource_state(), crane::grpc::CRANE_IDLE);
  EXPECT_TRUE(reconnected.responding());
  EXPECT_EQ(reconnected.control_state(), crane::grpc::CRANE_DRAIN);
  EXPECT_EQ(reconnected.state_reason(), "power-saving");
  ASSERT_TRUE(reconnected.has_outage());

  {
    crane::grpc::ModifyCranedStateRequest req;
    req.set_uid(1000);
    req.set_new_state(crane::grpc::CRANE_NONE);
    req.add_craned_ids("s1");
    const auto reply = g_meta_container->ChangeNodeState(req);
    ASSERT_EQ(reply.modified_nodes_size(), 1);
  }
  RestartCtld();
  const auto after_resume_restart = ReadNode("s1");
  EXPECT_EQ(after_resume_restart.control_state(), crane::grpc::CRANE_NONE);
  EXPECT_TRUE(after_resume_restart.state_reason().empty());
  EXPECT_FALSE(after_resume_restart.has_state_reason_uid());
  EXPECT_FALSE(after_resume_restart.has_outage());
  EXPECT_TRUE(after_resume_restart.has_registered());
}

TEST_F(FutureNodeTest, PowerStateAndAutoDrainSurviveRestart) {
  g_meta_container->CranedUp("s1", {});
  ASSERT_TRUE(
      g_meta_container->UpdateNodeDrainState("s1", true, "Prolog failed"));
  ASSERT_TRUE(g_meta_container->UpdateNodePowerState(
      "s1", crane::grpc::CRANE_POWER_POWEREDOFF));
  // Controlled power-off does not record an unexpected outage.
  g_meta_container->CranedDown("s1");

  RestartCtld();

  const auto node = ReadNode("s1");
  EXPECT_EQ(node.resource_state(), crane::grpc::CRANE_DOWN);
  EXPECT_TRUE(node.has_registered());
  EXPECT_EQ(node.control_state(), crane::grpc::CRANE_DRAIN);
  EXPECT_EQ(node.state_reason(), "Prolog failed");
  EXPECT_FALSE(node.has_state_reason_uid());
  EXPECT_FALSE(node.has_outage());
  EXPECT_EQ(node.power_state(), crane::grpc::CRANE_POWER_POWEREDOFF);

  // Reconnecting after restart must reconcile persisted POWEREDOFF back to
  // IDLE so a subsequent unexpected disconnect records an outage.
  g_meta_container->CranedUp("s1", {});
  const auto reconnected = ReadNode("s1");
  EXPECT_EQ(reconnected.power_state(), crane::grpc::CRANE_POWER_IDLE);
  g_meta_container->CranedDown("s1");
  EXPECT_TRUE(ReadNode("s1").has_outage());

  // Fault drain on an already-down node also persists across restarts.
  ASSERT_TRUE(Match("worker01", "10.0.1.1"));
  ASSERT_TRUE(g_meta_container->DrainNodeForFault(
      "f1", "Supervisor launch failed (not ready)"));
  RestartCtld();
  const auto faulted = ReadNode("f1");
  EXPECT_EQ(faulted.control_state(), crane::grpc::CRANE_DRAIN);
  EXPECT_EQ(faulted.state_reason(), "Supervisor launch failed (not ready)");
}

TEST_F(FutureNodeTest, ResetAndRemovedNodesClearPersistedRuntimeState) {
  ASSERT_EQ(Match("worker01", "10.0.1.1"), "f1");
  g_meta_container->CranedUp("f1", {});
  ASSERT_TRUE(
      g_meta_container->UpdateNodeDrainState("f1", true, "maintenance"));
  g_meta_container->CranedDown("f1");

  const auto reply = ResetToFuture({"f1"});
  ASSERT_EQ(reply.modified_nodes_size(), 1);
  // No nodes or runtime states remain, so the .nodes file is removed.
  const auto state_file = g_config.CraneCtldDbPath.string() + ".nodes";
  EXPECT_FALSE(std::filesystem::exists(state_file));

  RestartCtld();
  const auto reset_node = ReadNode("f1");
  EXPECT_EQ(reset_node.resource_state(), crane::grpc::CRANE_FUTURE);
  EXPECT_EQ(reset_node.control_state(), crane::grpc::CRANE_NONE);
  EXPECT_TRUE(reset_node.state_reason().empty());
  EXPECT_FALSE(reset_node.has_registered());
  EXPECT_FALSE(reset_node.has_outage());

  // Removing a configured node that had persisted runtime state prunes the
  // stale entry without failing controller startup.
  g_meta_container->CranedUp("s1", {});
  ASSERT_TRUE(
      g_meta_container->UpdateNodeDrainState("s1", true, "power-saving"));
  ASSERT_TRUE(std::filesystem::exists(state_file));

  g_config.Nodes.erase("s1");
  g_config.NodeOrder.erase(
      std::remove(g_config.NodeOrder.begin(), g_config.NodeOrder.end(), "s1"),
      g_config.NodeOrder.end());
  g_config.Partitions["batch"].nodes.erase("s1");

  RestartCtld();
  EXPECT_TRUE(ReadNode("s1").hostname().empty());
  EXPECT_FALSE(std::filesystem::exists(state_file));
}

TEST_F(FutureNodeTest, StaleReportsAfterFutureResetDoNotPolluteRebind) {
  ASSERT_EQ(Match("worker01", "10.0.1.1"), "f1");
  g_meta_container->CranedUp("f1", {});
  ASSERT_TRUE(g_meta_container->UpdateNodePowerState(
      "f1", crane::grpc::CRANE_POWER_POWEREDOFF));
  g_meta_container->CranedDown("f1");

  ASSERT_EQ(ResetToFuture({"f1"}).modified_nodes_size(), 1);

  // Late power-state or fault-drain reports for an unmapped FUTURE node must
  // be rejected and must not pollute a subsequent binding.
  EXPECT_FALSE(g_meta_container->UpdateNodePowerState(
      "f1", crane::grpc::CRANE_POWER_POWEREDOFF));
  EXPECT_FALSE(g_meta_container->DrainNodeForFault("f1", "late fault"));
  EXPECT_FALSE(g_meta_container->UpdateNodePowerState(
      "s1", static_cast<crane::grpc::CranedPowerState>(999)));

  ASSERT_EQ(Match("worker02", "10.0.1.2"), "f1");
  RestartCtld();
  const auto rebound = ReadNode("f1");
  EXPECT_EQ(rebound.node_hostname(), "worker02");
  EXPECT_EQ(rebound.control_state(), crane::grpc::CRANE_NONE);
  EXPECT_TRUE(rebound.state_reason().empty());
  EXPECT_EQ(rebound.power_state(), crane::grpc::CRANE_POWER_IDLE);
  EXPECT_FALSE(rebound.has_outage());
}

TEST_F(FutureNodeTest, DirtySnapshotReportsCallerErrorAndRecoversInBackground) {
  g_meta_container->CranedUp("s1", {});
  const std::filesystem::path state_file =
      g_config.CraneCtldDbPath.string() + ".nodes";
  const std::filesystem::path blocking_tmp = state_file.string() + ".tmp";

  // Wait for the async flush triggered by CranedUp to complete before
  // injecting a storage fault on .nodes.tmp.
  for (int i = 0; i < 40 && !std::filesystem::exists(state_file); ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  ASSERT_TRUE(std::filesystem::exists(state_file));

  // Inject a transient storage failure by creating a directory at .nodes.tmp
  // so open(O_WRONLY|O_CREAT|O_TRUNC) fails with EISDIR even as root.
  std::filesystem::create_directory(blocking_tmp);
  EXPECT_FALSE(
      g_meta_container->UpdateNodeDrainState("s1", true, "transient-disk-err"));
  EXPECT_EQ(ReadNode("s1").control_state(), crane::grpc::CRANE_DRAIN);
  EXPECT_EQ(ReadNode("s1").state_reason(), "transient-disk-err");

  // Admin ChangeNodeState also surfaces the persistence error while keeping
  // the in-memory drain reason updated.
  {
    crane::grpc::ModifyCranedStateRequest req;
    req.set_uid(1000);
    req.set_new_state(crane::grpc::CRANE_DRAIN);
    req.set_reason("admin-drain-during-io-err");
    req.add_craned_ids("s1");
    const auto reply = g_meta_container->ChangeNodeState(req);
    EXPECT_EQ(reply.modified_nodes_size(), 0);
    ASSERT_EQ(reply.not_modified_nodes_size(), 1);
    EXPECT_EQ(reply.not_modified_nodes(0), "s1");
    EXPECT_NE(reply.not_modified_reasons(0).find("persist"), std::string::npos);
  }
  EXPECT_EQ(ReadNode("s1").state_reason(), "admin-drain-during-io-err");

  // Remove the transient storage fault and verify the background retry loop
  // persists the dirty snapshot without any follow-up RPC.
  std::filesystem::remove(blocking_tmp);
  bool persisted = false;
  for (int i = 0; i < 40; ++i) {
    if (std::filesystem::exists(state_file)) {
      crane::grpc::NodeStateSnapshot snap;
      std::ifstream ifs(state_file, std::ios::binary);
      if (ifs && snap.ParseFromIstream(&ifs)) {
        for (const auto& st : snap.runtime_states()) {
          if (st.node_name() == "s1" && st.drain() &&
              st.state_reason() == "admin-drain-during-io-err") {
            persisted = true;
            break;
          }
        }
      }
    }
    if (persisted) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  ASSERT_TRUE(persisted);

  RestartCtld();
  const auto restored = ReadNode("s1");
  EXPECT_EQ(restored.control_state(), crane::grpc::CRANE_DRAIN);
  EXPECT_EQ(restored.state_reason(), "admin-drain-during-io-err");
  EXPECT_TRUE(restored.has_registered());
}

}  // namespace
