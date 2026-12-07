// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <gtest/gtest.h>

#include "crane/AffinityManager.h"

namespace {
NumaNodeInfo Domain(uint32_t id, std::set<uint32_t> cpus) {
  NumaNodeInfo node;
  node.numa_id = id;
  node.cpu_ids = std::move(cpus);
  return node;
}

TEST(AffinityManagerTest, BestFitAndLargestFirstWithBestFitTail) {
  AffinityManager affinity(
      AffinityManager::BuildCpuNumaMap(
          {Domain(8, {0, 2, 4, 6}), Domain(2, {1, 3, 5}), Domain(5, {7, 9})}),
      {0, 1, 2, 3, 4, 5, 6, 7, 9});
  EXPECT_TRUE(affinity.SelectCpus(0).empty());
  EXPECT_EQ(affinity.SelectCpus(2), (std::set<uint32_t>{7, 9}));
  EXPECT_EQ(affinity.SelectCpus(3), (std::set<uint32_t>{1, 3, 5}));
  EXPECT_EQ(affinity.SelectCpus(6), (std::set<uint32_t>{0, 2, 4, 6, 7, 9}));
  EXPECT_EQ(affinity.SelectCpus(8),
            (std::set<uint32_t>{0, 1, 2, 3, 4, 5, 6, 7}));
}

TEST(AffinityManagerTest, EqualCapacityDomainsAreSelectedOnceInIdOrder) {
  AffinityManager affinity(
      AffinityManager::BuildCpuNumaMap(
          {Domain(9, {0, 3}), Domain(2, {1, 4}), Domain(5, {2, 5})}),
      {0, 1, 2, 3, 4, 5});
  EXPECT_EQ(affinity.SelectCpus(3), (std::set<uint32_t>{1, 2, 4}));
  EXPECT_EQ(affinity.SelectCpus(6), (std::set<uint32_t>{0, 1, 2, 3, 4, 5}));
}

TEST(AffinityManagerTest, MissingTopologyAndUnmappedCpusRemainUsable) {
  EXPECT_EQ(AffinityManager::BuildCpuNumaMap({Domain(7, {})}), nullptr);
  AffinityManager unknown({}, {2, 100, 1024});
  EXPECT_EQ(unknown.SelectCpus(2), (std::set<uint32_t>{2, 100}));
  AffinityManager partial(
      AffinityManager::BuildCpuNumaMap({Domain(4, {2, 100}), Domain(7, {})}),
      {2, 8, 1024});
  EXPECT_EQ(partial.SelectCpus(3), (std::set<uint32_t>{2, 8, 1024}));
}

TEST(AffinityManagerTest, AllocateReleaseAndTrialCopyPreserveIndependentState) {
  const std::set<uint32_t> allocation{0, 1, 2, 3};
  auto topology = AffinityManager::BuildCpuNumaMap(
      {Domain(0, {0, 2, 4}), Domain(1, {1, 3, 5})});
  AffinityManager affinity(topology, {1, 3});
  auto trial = affinity;
  EXPECT_EQ(affinity.GetCpuNumaMap(), topology);
  EXPECT_EQ(trial.GetCpuNumaMap(), topology);
  trial.ReleaseCpus({0, 2});
  EXPECT_EQ(trial.SelectCpus(2), (std::set<uint32_t>{0, 2}));
  EXPECT_EQ(affinity.SelectCpus(2), (std::set<uint32_t>{1, 3}));
  affinity.ReleaseCpus({0, 2});
  EXPECT_EQ(affinity.SelectCpus(2), trial.SelectCpus(2));
  affinity.AllocateCpus({0, 2});
  EXPECT_EQ(affinity.SelectCpus(2), (std::set<uint32_t>{1, 3}));
  affinity.ReleaseCpus({0, 2});
  EXPECT_EQ(affinity.SelectCpus(4), allocation);
}

TEST(AffinityManagerTest, ResourceSelectionDoesNotConsumeFailedCandidates) {
  ResourceInNodeV3 available;
  available.GetCpuSet().cpu_count = cpu_t{4};
  available.GetCpuSet().core_ids = {0, 1, 2, 3};
  AffinityManager affinity(
      AffinityManager::BuildCpuNumaMap({Domain(0, {0, 2}), Domain(1, {1, 3})}),
      available.GetCpuSet().core_ids);
  ResourceView request;
  request.SetCpuCount(cpu_t{2});
  request.GetGresMap()["gpu"].total = 1;
  ResourceInNodeV3 selected;
  selected.GetCpuSet().core_ids = {99};
  EXPECT_FALSE(
      request.GetFeasibleResourceInNode(available, &selected, &affinity));
  EXPECT_EQ(selected.GetCpuSet().core_ids, (std::set<uint32_t>{99}));
  request.GetGresMap().clear();
  ASSERT_TRUE(
      request.GetFeasibleResourceInNode(available, &selected, &affinity));
  EXPECT_EQ(selected.GetCpuSet().core_ids, (std::set<uint32_t>{0, 2}));
  EXPECT_EQ(affinity.SelectCpus(2), selected.GetCpuSet().core_ids);

  request.SetCpuCount(cpu_t{0.5});
  ASSERT_TRUE(
      request.GetFeasibleResourceInNode(available, &selected, &affinity));
  EXPECT_TRUE(selected.GetCpuSet().core_ids.empty());
  EXPECT_EQ(selected.GetCpuSet().cpu_count, cpu_t{0.5});
  available.GetCpuSet().core_ids.clear();
  request.SetCpuCount(cpu_t{2});
  ASSERT_TRUE(
      request.GetFeasibleResourceInNode(available, &selected, &affinity));
  EXPECT_TRUE(selected.GetCpuSet().core_ids.empty());
}
}  // namespace
