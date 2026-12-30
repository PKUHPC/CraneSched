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
}  // namespace
