// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <gtest/gtest.h>

#include <limits>
#include <stdexcept>

#include "crane/PublicHeader.h"

namespace {
class SharedResourceTest : public testing::Test {
 protected:
  static ResourceView Request(uint64_t count, std::string type = {}) {
    ResourceView request;
    auto& gres = request.GetGresMap()["shard"];
    gres.total = count;
    if (!type.empty()) gres.specified[type] = count;
    return request;
  }

  static ResourceInNodeV3 Inventory(uint64_t total = 10,
                                    uint64_t capacity = 1003) {
    ResourceInNodeV3 resource;
    resource.SetSharedInventory();
    resource.GetSharedDevices() = NormalizeSharedDevices(
        {{"/dev/nvidia3", "a100", "gpu/0000:03:00/vidmem"}},
        {{"", {"/dev/nvidia3"}, total}}, true);
    auto& device = resource.GetSharedDevices().at("/dev/nvidia3");
    device.set_pci_addr("0000:03:00.0");
    device.set_capacity_bytes(capacity);
    device.set_quota_bytes(total == 0 ? 0 : (capacity / total) * total);
    device.set_discovery_state(crane::grpc::SHARED_DEVICE_USABLE);
    resource.GetGres()["gpu"]["a100"].insert("/dev/nvidia3");
    return resource;
  }
};

TEST_F(SharedResourceTest, CountsAndExactQuotaAreNotPhysicalSlotCardinality) {
  auto inventory = Inventory();
  ResourceInNodeV3 allocation;
  ASSERT_TRUE(Request(4).GetFeasibleResourceInNode(inventory, &allocation));
  ASSERT_EQ(allocation.GetSharedDevices().size(), 1);
  EXPECT_TRUE(allocation.GetGres().IsZero());
  EXPECT_FALSE(allocation.IsSharedInventory());
  EXPECT_EQ(allocation.GetSharedDevices().begin()->second.quota_bytes(), 400);
  EXPECT_EQ(allocation.ToResourceView().GetGresMap().at("shard").total, 4);
  EXPECT_EQ(inventory.GetSharedDevices().begin()->second.shard_count(), 10);

  ResourceView aggregate;
  aggregate += allocation;
  aggregate += allocation;
  EXPECT_EQ(aggregate.GetGresMap().at("shard").total, 8);
  aggregate -= allocation;
  EXPECT_EQ(aggregate.GetGresMap().at("shard").total, 4);
}

TEST_F(SharedResourceTest, SharedAndExclusiveOwnershipCannotOverlap) {
  auto inventory = Inventory();
  ResourceInNodeV3 allocation;
  ASSERT_TRUE(Request(4).GetFeasibleResourceInNode(inventory, &allocation));
  inventory -= allocation;
  EXPECT_EQ(inventory.ToResourceView().GpuCount(), 0);
  EXPECT_EQ(inventory.ToResourceView().GetGresMap().at("shard").total, 6);

  ResourceView whole;
  whole.GetGresMap()["gpu"].total = 1;
  ResourceInNodeV3 exclusive;
  EXPECT_FALSE(whole.GetFeasibleResourceInNode(inventory, &exclusive));
  inventory += allocation;
  ASSERT_TRUE(whole.GetFeasibleResourceInNode(inventory, &exclusive));
  inventory -= exclusive;
  EXPECT_EQ(inventory.GetSharedDevices().begin()->second.shard_count(), 0);
  EXPECT_FALSE(Request(1).GetFeasibleResourceInNode(inventory, &allocation));
  inventory += exclusive;
  EXPECT_EQ(inventory.ToResourceView().GpuCount(), 1);
  EXPECT_EQ(inventory.GetSharedDevices().begin()->second.shard_count(), 10);
}

TEST_F(SharedResourceTest, AllocationAccumulatorNeverInventsExclusiveShards) {
  auto inventory = Inventory();
  ResourceInNodeV3 allocation;
  ASSERT_TRUE(Request(4).GetFeasibleResourceInNode(inventory, &allocation));
  ResourceInNodeV3 in_use;
  in_use += allocation;
  EXPECT_EQ(in_use.GetSharedDevices().begin()->second.shard_count(), 4);
  in_use -= allocation;
  EXPECT_TRUE(in_use.IsZero());

  ResourceView whole;
  whole.GetGresMap()["gpu"].total = 1;
  ResourceInNodeV3 exclusive;
  ASSERT_TRUE(whole.GetFeasibleResourceInNode(inventory, &exclusive));
  in_use += exclusive;
  EXPECT_EQ(in_use.ToResourceView().GpuCount(), 1);
  EXPECT_TRUE(in_use.GetSharedDevices().empty());
  in_use -= exclusive;
  EXPECT_TRUE(in_use.IsZero());
}

TEST_F(SharedResourceTest,
       SuballocationsConsumeOnlyParentAndCanSharePhysicalGpu) {
  auto node = Inventory();
  ResourceInNodeV3 parent;
  ASSERT_TRUE(Request(6, "a100").GetFeasibleResourceInNode(node, &parent));
  node -= parent;
  auto parent_available = parent;
  ResourceInNodeV3 first, second;
  ASSERT_TRUE(Request(4).GetFeasibleResourceInNode(parent_available, &first));
  parent_available -= first;
  EXPECT_FALSE(Request(3).GetFeasibleResourceInNode(parent_available, &second));
  ASSERT_TRUE(Request(2).GetFeasibleResourceInNode(parent_available, &second));
  parent_available -= second;
  EXPECT_TRUE(parent_available.IsZero());
  EXPECT_EQ(node.GetSharedDevices().begin()->second.shard_count(), 4);
  EXPECT_EQ(first.GetSharedDevices().begin()->first,
            second.GetSharedDevices().begin()->first);
  parent_available += first;
  parent_available += second;
  EXPECT_EQ(parent_available.GetSharedDevices().begin()->second.shard_count(),
            6);
}

TEST_F(SharedResourceTest, SnapshotMismatchAndOverReleaseDoNotMutateState) {
  auto inventory = Inventory();
  ResourceInNodeV3 allocation;
  ASSERT_TRUE(Request(4).GetFeasibleResourceInNode(inventory, &allocation));
  inventory -= allocation;
  auto changed = allocation;
  changed.GetSharedDevices().begin()->second.set_region("replacement-region");
  EXPECT_FALSE(changed <= inventory);
  EXPECT_THROW(inventory += changed, std::invalid_argument);
  EXPECT_EQ(inventory.GetSharedDevices().begin()->second.shard_count(), 6);
  inventory += allocation;
  EXPECT_THROW(inventory += allocation, std::invalid_argument);
  EXPECT_EQ(inventory.GetSharedDevices().begin()->second.shard_count(), 10);
}

TEST_F(SharedResourceTest, PersistedSnapshotRetainsMappingAndInventoryRole) {
  auto inventory = Inventory();
  ResourceInNodeV3 allocation;
  ASSERT_TRUE(Request(3).GetFeasibleResourceInNode(inventory, &allocation));
  auto wire = static_cast<crane::grpc::ResourceInNodeV3>(allocation);
  ResourceInNodeV3 restored(wire);
  EXPECT_TRUE(
      SameSharedDeviceSnapshot(restored.GetSharedDevices().begin()->second,
                               allocation.GetSharedDevices().begin()->second));
  EXPECT_EQ(restored.GetSharedDevices().begin()->second.quota_bytes(), 300);
  EXPECT_EQ(restored.ToResourceView().GetGresMap().at("shard").total, 3);
  EXPECT_TRUE(
      ResourceInNodeV3(static_cast<crane::grpc::ResourceInNodeV3>(inventory))
          .IsSharedInventory());
  wire.mutable_shared_devices()->begin()->second.set_quota_bytes(301);
  EXPECT_THROW(ResourceInNodeV3 invalid(wire), std::invalid_argument);
}

TEST_F(SharedResourceTest,
       EnforcementMissingCapacityAndExcludedNodesFailClosed) {
  auto inventory = Inventory();
  auto& device = inventory.GetSharedDevices().begin()->second;
  device.set_capacity_bytes(0);
  device.set_quota_bytes(0);
  ResourceInNodeV3 allocation;
  EXPECT_FALSE(Request(1).GetFeasibleResourceInNode(inventory, &allocation));
  device.set_enforce_device_memory(false);
  EXPECT_TRUE(Request(1).GetFeasibleResourceInNode(inventory, &allocation));
  device.set_discovery_state(crane::grpc::SHARED_DEVICE_EXCLUDED);
  EXPECT_FALSE(Request(1).GetFeasibleResourceInNode(inventory, &allocation));
  device.set_discovery_state(crane::grpc::SHARED_DEVICE_USABLE);
  device.set_enforce_device_memory(true);
  device.set_capacity_bytes(9);  // A positive count cannot map to zero bytes.
  EXPECT_FALSE(Request(1).GetFeasibleResourceInNode(inventory, &allocation));
}

TEST_F(SharedResourceTest, ZeroAndConflictingRequestsDoNotBecomeAllocations) {
  ResourceInNodeV3 empty, allocation;
  auto zero = Request(0, "missing");
  EXPECT_TRUE(zero.GetFeasibleResourceInNode(empty, &allocation));
  EXPECT_TRUE(zero <= empty);
  EXPECT_TRUE(allocation.IsZero());
  auto mixed = Request(1);
  mixed.GetGresMap()["gpu"].total = 1;
  EXPECT_FALSE(mixed.GetFeasibleResourceInNode(Inventory(), &allocation));
  EXPECT_FALSE(
      Request(1, "h100").GetFeasibleResourceInNode(Inventory(), &allocation));
}

TEST_F(SharedResourceTest, LargeCountsRejectOverflowWithoutCorruptingLedger) {
  const auto maximum = std::numeric_limits<uint64_t>::max();
  GresCount count(maximum);
  EXPECT_THROW(count += GresCount(1), std::overflow_error);
  EXPECT_EQ(count.total, maximum);
  EXPECT_THROW(count *= 2, std::overflow_error);
  EXPECT_EQ(count.total, maximum);
  auto inventory = Inventory(maximum, maximum);
  ResourceInNodeV3 allocation;
  ASSERT_TRUE(
      Request(maximum).GetFeasibleResourceInNode(inventory, &allocation));
  EXPECT_EQ(allocation.GetSharedDevices().begin()->second.quota_bytes(),
            maximum);
  inventory -= allocation;
  EXPECT_EQ(inventory.GetSharedDevices().begin()->second.shard_count(), 0);
  inventory += allocation;
  EXPECT_EQ(inventory.GetSharedDevices().begin()->second.shard_count(),
            maximum);
}

TEST_F(SharedResourceTest, ExplicitSingleGpuConfigValidation) {
  EXPECT_TRUE(
      NormalizeSharedDevices({{"gpu0", "a100", ""}}, {}, false).empty());
  EXPECT_TRUE(
      NormalizeSharedDevices({{"gpu0", "a100", "", 2}}, {}, false).empty());
  const auto devices =
      NormalizeSharedDevices({{"gpu0", "actual_gpu_type", "region0"}},
                             {{"legacy_shard_type", {"gpu0"}, 4}}, false);
  EXPECT_EQ(devices.at("gpu0").type(), "actual_gpu_type");
  EXPECT_EQ(devices.at("gpu0").shard_total(), 4);
  EXPECT_EQ(devices.at("gpu0").discovery_state(),
            crane::grpc::SHARED_DEVICE_UNKNOWN);

  std::vector<SharedGpuConfig> gpus{{"gpu0", "a100", "region0"},
                                    {"gpu1", "a100", "region1"}};
  EXPECT_THROW(NormalizeSharedDevices(gpus, {{"", {"missing"}, 1}}, true),
               std::invalid_argument);
  EXPECT_THROW(NormalizeSharedDevices(gpus, {{"", {"gpu0", "gpu0"}, 2}}, true),
               std::invalid_argument);
  EXPECT_THROW(NormalizeSharedDevices(gpus, {{"", {"gpu0", "gpu1"}, 2}}, true),
               std::invalid_argument);
  EXPECT_THROW(NormalizeSharedDevices(gpus, {{"", {}, 2}}, true),
               std::invalid_argument);
  EXPECT_THROW(
      NormalizeSharedDevices(gpus, {{"", {"gpu0"}, 1}, {"", {}, 1}}, true),
      std::invalid_argument);
  EXPECT_THROW(NormalizeSharedDevices(gpus, {{"", {"gpu0"}, 0}}, true),
               std::invalid_argument);
  EXPECT_THROW(NormalizeSharedDevices({{"gpu0", "a100", "region0", 2}},
                                      {{"", {"gpu0"}, 1}}, true),
               std::invalid_argument);
  gpus[0].region.clear();
  EXPECT_THROW(NormalizeSharedDevices(gpus, {{"", {"gpu0"}, 1}}, true),
               std::invalid_argument);
  gpus[0].region = "region0";
  gpus[1].region = "region0";
  EXPECT_THROW(NormalizeSharedDevices(gpus, {{"", {"gpu0"}, 1}}, true),
               std::invalid_argument);
  gpus[1].region = "region1";
  const auto max_devices = NormalizeSharedDevices(
      gpus, {{"", {"gpu0"}, std::numeric_limits<uint64_t>::max()}}, true);
  EXPECT_EQ(max_devices.at("gpu0").shard_total(),
            std::numeric_limits<uint64_t>::max());
}
}  // namespace
