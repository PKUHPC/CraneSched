// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <utility>

#include "CtldPublicDefs.h"
#include "Node/CranedMetaContainer.h"

namespace {
class ShardLifecycleTest : public ::testing::Test {
 protected:
  void SetUp() override {
    nodes_ = std::exchange(g_config.Nodes, {});
    partitions_ = std::exchange(g_config.Partitions, {});
    container_ = std::move(g_meta_container);
    plugin_enabled_ = std::exchange(g_config.Plugin.Enabled, false);

    auto node = std::make_shared<Ctld::Config::Node>();
    node->cpu = 8;
    node->memory_bytes = 1ULL << 30;
    node->node_hostname = node->node_addr = "shard-n1";
    node->dedicated_resource["gpu"]["a100"].insert("/dev/nvidia3");
    node->shared_devices = NormalizeSharedDevices(
        {{"/dev/nvidia3", "a100", "nvidia/0000:03:00/vidmem"}},
        {{"", {"/dev/nvidia3"}, 16}}, true);
    g_config.Nodes["shard-n1"] = node;
    g_config.Partitions["shard-part"].nodes.insert("shard-n1");
    g_meta_container = std::make_unique<Ctld::CranedMetaContainer>();
    g_meta_container->InitFromConfig(g_config);
  }

  void TearDown() override {
    g_meta_container = std::move(container_);
    g_config.Nodes = std::move(nodes_);
    g_config.Partitions = std::move(partitions_);
    g_config.Plugin.Enabled = plugin_enabled_;
  }

  crane::grpc::CranedRemoteMeta Remote(bool advertise_protocol = true) {
    crane::grpc::CranedRemoteMeta remote;
    if (!advertise_protocol) return remote;
    remote.set_shard_protocol_version(kShardProtocolVersion);
    auto device =
        g_config.Nodes.at("shard-n1")->shared_devices.at("/dev/nvidia3");
    device.set_pci_addr("0000:03:00.0");
    device.set_capacity_bytes(16ULL << 30);
    device.set_quota_bytes(16ULL << 30);
    device.set_discovery_state(crane::grpc::SHARED_DEVICE_USABLE);
    (*remote.mutable_shared_devices())[device.slot_id()] = device;
    return remote;
  }

  ResourceInNodeV3 Plan(uint64_t count) {
    ResourceView request;
    request.SetCpuCount(cpu_t{1});
    request.SetMemoryBytes(1ULL << 20);
    request.SetMemorySwBytes(1ULL << 20);
    request.GetGresMap()["shard"] = GresCount(count);
    ResourceInNodeV3 selected;
    auto node = g_meta_container->GetCranedMetaPtr("shard-n1");
    return request.GetFeasibleResourceInNode(node->res_avail, &selected)
               ? selected
               : ResourceInNodeV3{};
  }

  ResourceInNodeV3 PlanWholeGpu() {
    ResourceView request;
    request.SetCpuCount(cpu_t{1});
    request.SetMemoryBytes(1ULL << 20);
    request.SetMemorySwBytes(1ULL << 20);
    request.GetGresMap()["gpu"] = GresCount(1);
    ResourceInNodeV3 selected;
    auto node = g_meta_container->GetCranedMetaPtr("shard-n1");
    return request.GetFeasibleResourceInNode(node->res_avail, &selected)
               ? selected
               : ResourceInNodeV3{};
  }

  ResourceV3 Wrap(ResourceInNodeV3 resource) {
    ResourceV3 result;
    if (!resource.IsZero()) result.AddResourceInNode("shard-n1", resource);
    return result;
  }

  uint64_t FreeSlots() {
    auto node = g_meta_container->GetCranedMetaPtr("shard-n1");
    return node->res_avail.GetSharedDevices().at("/dev/nvidia3").shard_count();
  }

 private:
  decltype(g_config.Nodes) nodes_;
  decltype(g_config.Partitions) partitions_;
  std::unique_ptr<Ctld::CranedMetaContainer> container_;
  bool plugin_enabled_{};
};

TEST_F(ShardLifecycleTest, RegistrationPublishesUsableSharedInventory) {
  auto remote = Remote();
  ASSERT_TRUE(
      g_meta_container->ValidateSharedDeviceRegistration("shard-n1", remote)
          .empty());
  g_meta_container->CranedUp("shard-n1", remote);
  {
    auto node = g_meta_container->GetCranedMetaPtr("shard-n1");
    EXPECT_TRUE(node->alive);
    const auto& device = node->res_avail.GetSharedDevices().at("/dev/nvidia3");
    EXPECT_EQ(device.shard_count(), 16);
    EXPECT_EQ(device.discovery_state(), crane::grpc::SHARED_DEVICE_USABLE);
  }
  auto allocation = Plan(4);
  ASSERT_EQ(allocation.GetSharedDevices().size(), 1);
  EXPECT_EQ(allocation.GetSharedDevices().at("/dev/nvidia3").shard_count(), 4);
}

TEST_F(ShardLifecycleTest, OldDaemonCannotAcquireShard) {
  auto remote = Remote(false);
  ASSERT_TRUE(
      g_meta_container->ValidateSharedDeviceRegistration("shard-n1", remote)
          .empty());
  g_meta_container->CranedUp("shard-n1", remote);
  {
    auto node = g_meta_container->GetCranedMetaPtr("shard-n1");
    EXPECT_TRUE(node->alive);
    EXPECT_EQ(
        node->res_avail.GetSharedDevices().at("/dev/nvidia3").discovery_state(),
        crane::grpc::SHARED_DEVICE_EXCLUDED);
  }
  EXPECT_TRUE(Plan(1).IsZero());
}

TEST_F(ShardLifecycleTest, RegistrationRejectsMismatchedMapping) {
  auto remote = Remote();
  auto* reported = &(*remote.mutable_shared_devices())["/dev/nvidia3"];
  reported->set_region("other-region");
  EXPECT_FALSE(
      g_meta_container->ValidateSharedDeviceRegistration("shard-n1", remote)
          .empty());
  auto node = g_meta_container->GetCranedMetaPtr("shard-n1");
  EXPECT_TRUE(node->drain);
  EXPECT_FALSE(node->state_reason.empty());
}

TEST_F(ShardLifecycleTest, RegistrationRejectsZeroByteEnforcementQuota) {
  auto remote = Remote();
  auto* reported = &(*remote.mutable_shared_devices())["/dev/nvidia3"];
  reported->set_capacity_bytes(9);
  reported->set_quota_bytes(0);
  EXPECT_FALSE(
      g_meta_container->ValidateSharedDeviceRegistration("shard-n1", remote)
          .empty());
}
TEST_F(ShardLifecycleTest, SharedJobsFillCapacityAndReleaseIdempotently) {
  auto remote = Remote();
  ASSERT_TRUE(
      g_meta_container->ValidateSharedDeviceRegistration("shard-n1", remote)
          .empty());
  g_meta_container->CranedUp("shard-n1", remote);

  auto first = Wrap(Plan(10));
  ASSERT_FALSE(first.IsZero());
  ASSERT_TRUE(g_meta_container->MallocResources(1, first));
  EXPECT_EQ(FreeSlots(), 6);
  EXPECT_TRUE(g_meta_container->MallocResources(1, first));

  auto over = first;
  auto& over_device = over.At("shard-n1").GetSharedDevices().at("/dev/nvidia3");
  over_device.set_shard_count(7);
  over_device.set_quota_bytes(7 * (over_device.capacity_bytes() / 16));
  EXPECT_FALSE(g_meta_container->MallocResources(2, over));
  EXPECT_EQ(FreeSlots(), 6);

  g_meta_container->FreeResourceFromNode("shard-n1", 1);
  EXPECT_EQ(FreeSlots(), 16);
  ASSERT_TRUE(g_meta_container->MallocResources(2, first));
  EXPECT_EQ(FreeSlots(), 6);
  g_meta_container->FreeResourceFromNode("shard-n1", 2);
  EXPECT_EQ(FreeSlots(), 16);
  g_meta_container->FreeResourceFromNode("shard-n1", 2);
  EXPECT_EQ(FreeSlots(), 16);
}

TEST_F(ShardLifecycleTest, WholeGpuAndShardsExcludeEachOtherBothWays) {
  auto remote = Remote();
  g_meta_container->CranedUp("shard-n1", remote);

  auto whole = Wrap(PlanWholeGpu());
  ASSERT_FALSE(whole.IsZero());
  ASSERT_TRUE(g_meta_container->MallocResources(11, whole));
  EXPECT_EQ(FreeSlots(), 0);
  EXPECT_TRUE(Plan(1).IsZero());
  g_meta_container->FreeResourceFromNode("shard-n1", 11);
  EXPECT_EQ(FreeSlots(), 16);

  auto shard = Wrap(Plan(1));
  ASSERT_FALSE(shard.IsZero());
  ASSERT_TRUE(g_meta_container->MallocResources(12, shard));
  EXPECT_EQ(FreeSlots(), 15);
  EXPECT_TRUE(PlanWholeGpu().IsZero());
  g_meta_container->FreeResourceFromNode("shard-n1", 12);
  EXPECT_EQ(FreeSlots(), 16);
  EXPECT_FALSE(PlanWholeGpu().IsZero());
}

TEST_F(ShardLifecycleTest, RecoveryRestoresInventoryFromSnapshot) {
  auto remote = Remote();
  ResourceInNodeV3 snapshot;
  auto device = remote.shared_devices().at("/dev/nvidia3");
  device.set_shard_count(4);
  device.set_quota_bytes(4 * (device.capacity_bytes() / 16));
  snapshot.GetCpuSet().cpu_count = cpu_t{1};
  snapshot.SetMemoryBytes(1);
  snapshot.SetMemorySwBytes(1);
  snapshot.GetSharedDevices().emplace("/dev/nvidia3", device);
  ResourceV3 allocation;
  allocation.AddResourceInNode("shard-n1", snapshot);

  ASSERT_TRUE(g_meta_container->MallocResources(21, allocation, true));
  EXPECT_EQ(FreeSlots(), 12);
  EXPECT_TRUE(g_meta_container->MallocResources(21, allocation, true));
  EXPECT_EQ(FreeSlots(), 12);

  EXPECT_TRUE(
      g_meta_container->ValidateSharedDeviceRegistration("shard-n1", remote)
          .empty());
  g_meta_container->CranedUp("shard-n1", remote);
  EXPECT_EQ(FreeSlots(), 12);
  {
    auto node = g_meta_container->GetCranedMetaPtr("shard-n1");
    EXPECT_EQ(
        node->res_in_use.GetSharedDevices().at("/dev/nvidia3").shard_count(),
        4);
  }
}

TEST_F(ShardLifecycleTest, RecoveryPreservesCountsWithoutDiscoveryMetadata) {
  g_config.Nodes.at("shard-n1")->shared_devices = NormalizeSharedDevices(
      {{"/dev/nvidia3", "a100", "nvidia/0000:03:00/vidmem"}},
      {{"", {"/dev/nvidia3"}, 16}}, false);
  g_meta_container = std::make_unique<Ctld::CranedMetaContainer>();
  g_meta_container->InitFromConfig(g_config);

  auto device = g_meta_container->GetCranedMetaPtr("shard-n1")
                    ->res_total.GetSharedDevices()
                    .at("/dev/nvidia3");
  EXPECT_EQ(device.discovery_state(), crane::grpc::SHARED_DEVICE_UNKNOWN);
  EXPECT_TRUE(device.pci_addr().empty());
  EXPECT_EQ(device.capacity_bytes(), 0);

  auto make_allocation = [&] {
    ResourceInNodeV3 snapshot;
    snapshot.GetCpuSet().cpu_count = cpu_t{1};
    snapshot.SetMemoryBytes(1ULL << 20);
    snapshot.SetMemorySwBytes(1ULL << 20);
    auto allocated = device;
    allocated.set_shard_count(4);
    allocated.set_quota_bytes(0);
    snapshot.GetSharedDevices().emplace("/dev/nvidia3", allocated);
    ResourceV3 allocation;
    allocation.AddResourceInNode("shard-n1", snapshot);
    return allocation;
  };
  auto first = make_allocation();
  auto second = make_allocation();
  ASSERT_TRUE(g_meta_container->MallocResources(31, first, true));
  ASSERT_TRUE(g_meta_container->MallocResources(32, second, true));
  EXPECT_EQ(FreeSlots(), 8);
  g_meta_container->FreeResourceFromNode("shard-n1", 31);
  EXPECT_EQ(FreeSlots(), 12);
  g_meta_container->FreeResourceFromNode("shard-n1", 32);
  EXPECT_EQ(FreeSlots(), 16);
}

TEST_F(ShardLifecycleTest, LegacyDedicatedShardRecoveryBlocksSharedInventory) {
  ResourceInNodeV3 snapshot;
  snapshot.GetCpuSet().cpu_count = cpu_t{1};
  snapshot.SetMemoryBytes(1ULL << 20);
  snapshot.SetMemorySwBytes(1ULL << 20);
  snapshot.GetGres()["shard"]["generic"].insert("/dev/shard0");
  ResourceV3 allocation;
  allocation.AddResourceInNode("shard-n1", snapshot);

  ASSERT_TRUE(g_meta_container->MallocResources(41, allocation, true));
  EXPECT_EQ(FreeSlots(), 0);
  EXPECT_TRUE(Plan(1).IsZero());
  EXPECT_TRUE(PlanWholeGpu().IsZero());
  auto remote = Remote();
  EXPECT_TRUE(
      g_meta_container->ValidateSharedDeviceRegistration("shard-n1", remote)
          .empty());
  g_meta_container->CranedUp("shard-n1", remote);
  {
    auto node = g_meta_container->GetCranedMetaPtr("shard-n1");
    EXPECT_FALSE(node->drain);
  }
  EXPECT_EQ(FreeSlots(), 0);

  g_meta_container->FreeResourceFromNode("shard-n1", 41);
  EXPECT_EQ(FreeSlots(), 16);
  EXPECT_FALSE(PlanWholeGpu().IsZero());
}

TEST_F(ShardLifecycleTest, RejectsEmptyAllocationAndRecomputesReleaseOrder) {
  EXPECT_FALSE(g_meta_container->MallocResources(60, ResourceV3{}, false));
  EXPECT_FALSE(g_meta_container->MallocResources(60, ResourceV3{}, true));

  for (const bool release_whole_first : {true, false}) {
    SCOPED_TRACE(release_whole_first ? "whole-first" : "legacy-first");
    ResourceInNodeV3 whole;
    whole.GetCpuSet().cpu_count = cpu_t{1};
    whole.SetMemoryBytes(1ULL << 20);
    whole.SetMemorySwBytes(1ULL << 20);
    whole.GetGres()["gpu"]["a100"].insert("/dev/nvidia3");
    ResourceInNodeV3 legacy;
    legacy.GetCpuSet().cpu_count = cpu_t{1};
    legacy.SetMemoryBytes(1ULL << 20);
    legacy.SetMemorySwBytes(1ULL << 20);
    legacy.GetGres()["shard"]["generic"].insert("/dev/shard0");
    ResourceV3 whole_allocation;
    whole_allocation.AddResourceInNode("shard-n1", whole);
    ResourceV3 legacy_allocation;
    legacy_allocation.AddResourceInNode("shard-n1", legacy);
    ASSERT_TRUE(g_meta_container->MallocResources(70, whole_allocation, true));
    ASSERT_TRUE(g_meta_container->MallocResources(71, legacy_allocation, true));
    EXPECT_EQ(FreeSlots(), 0);
    EXPECT_TRUE(PlanWholeGpu().IsZero());

    if (release_whole_first) {
      g_meta_container->FreeResourceFromNode("shard-n1", 70);
      EXPECT_EQ(FreeSlots(), 0);
      g_meta_container->FreeResourceFromNode("shard-n1", 71);
    } else {
      g_meta_container->FreeResourceFromNode("shard-n1", 71);
      EXPECT_EQ(FreeSlots(), 0);
      g_meta_container->FreeResourceFromNode("shard-n1", 70);
    }
    EXPECT_EQ(FreeSlots(), 16);
    EXPECT_FALSE(PlanWholeGpu().IsZero());
  }
}

}  // namespace
