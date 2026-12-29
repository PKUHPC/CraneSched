/**
 * Copyright (c) 2024 Peking University and Peking University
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

#include <string>
#include <vector>

#include "Database/DbClient.h"

namespace {

using Ctld::MongodbClient;

TEST(DbSchemaMigrationTest, ParseLegacyDeviceMapEmptyAndEmptyObject) {
  std::string err;
  auto empty = MongodbClient::ParseLegacyDeviceMapJson("", &err);
  ASSERT_TRUE(empty.has_value()) << err;
  EXPECT_TRUE(empty->empty());

  auto ws = MongodbClient::ParseLegacyDeviceMapJson("   \t\n ", &err);
  ASSERT_TRUE(ws.has_value()) << err;
  EXPECT_TRUE(ws->empty());

  auto obj = MongodbClient::ParseLegacyDeviceMapJson("{}", &err);
  ASSERT_TRUE(obj.has_value()) << err;
  EXPECT_TRUE(obj->empty());
}

TEST(DbSchemaMigrationTest, ParseLegacyDeviceMapConvertsLegacyFormat) {
  std::string err;
  const std::string raw =
      R"({ "npu" : { "untyped_req_count" : 0, "type_map" : { "910B3" : 1 } } })";
  auto parsed = MongodbClient::ParseLegacyDeviceMapJson(raw, &err);
  ASSERT_TRUE(parsed.has_value()) << err;
  ASSERT_EQ(parsed->size(), 1u);
  const auto it = parsed->find("npu");
  ASSERT_NE(it, parsed->end());
  EXPECT_EQ(it->second.total, 1u);
  ASSERT_EQ(it->second.specified.size(), 1u);
  EXPECT_EQ(it->second.specified.at("910B3"), 1u);
}

TEST(DbSchemaMigrationTest, ParseLegacyDeviceMapSumsUntypedAndMultipleTypes) {
  std::string err;
  const std::string raw =
      R"({"gpu":{"untyped_req_count":2,"type_map":{"A100":3,"H100":1}},"fpga":{"untyped_req_count":4,"type_map":{}}})";
  auto parsed = MongodbClient::ParseLegacyDeviceMapJson(raw, &err);
  ASSERT_TRUE(parsed.has_value()) << err;
  ASSERT_EQ(parsed->size(), 2u);

  const auto& gpu = parsed->at("gpu");
  EXPECT_EQ(gpu.total, 6u);
  EXPECT_EQ(gpu.specified.at("A100"), 3u);
  EXPECT_EQ(gpu.specified.at("H100"), 1u);

  const auto& fpga = parsed->at("fpga");
  EXPECT_EQ(fpga.total, 4u);
  EXPECT_TRUE(fpga.specified.empty());
}

TEST(DbSchemaMigrationTest, ParseLegacyDeviceMapAcceptsModernJsonString) {
  std::string err;
  const std::string raw = R"({"npu":{"total":3,"type_count_map":{"910B3":2}}})";
  auto parsed = MongodbClient::ParseLegacyDeviceMapJson(raw, &err);
  ASSERT_TRUE(parsed.has_value()) << err;
  ASSERT_EQ(parsed->size(), 1u);
  EXPECT_EQ(parsed->at("npu").total, 3u);
  EXPECT_EQ(parsed->at("npu").specified.at("910B3"), 2u);
}

TEST(DbSchemaMigrationTest, ParseLegacyDeviceMapRejectsMalformedOrAmbiguous) {
  const std::vector<std::string> invalid_inputs = {
      "not json",
      "[]",
      R"({"npu": "bad"})",
      R"({"npu": {}})",
      R"({"npu": {"untyped_req_count": -1, "type_map": {}}})",
      R"({"npu": {"untyped_req_count": 0, "type_map": {"910B3": -2}}})",
      R"({"npu": {"untyped_req_count": 1, "total": 1}})",
      R"({"npu": {"total": 1, "type_count_map": {"910B3": 2}}})",
      R"({"npu": {"untyped_req_count": 0, "type_map": {"910B3": 1, "910B3": 2}}})",
      R"({"npu": {"untyped_req_count": 0, "type_map": {"910B3": 1}}, "npu": {"untyped_req_count": 0, "type_map": {"910B3": 1}}})",
      R"({"npu": {"unknown_field": 1}})",
  };
  for (const auto& input : invalid_inputs) {
    std::string err;
    auto parsed = MongodbClient::ParseLegacyDeviceMapJson(input, &err);
    EXPECT_FALSE(parsed.has_value()) << "Expected failure for input: " << input;
    EXPECT_FALSE(err.empty()) << "Expected error message for input: " << input;
  }
}

TEST(DbSchemaMigrationTest, InferNodenameListExpandsRangesWithLeadingZeros) {
  std::string err;
  auto hosts =
      MongodbClient::InferNodenameListFromNodelist("node[07-08]", 2, &err);
  ASSERT_TRUE(hosts.has_value()) << err;
  EXPECT_EQ(*hosts, (std::vector<std::string>{"node07", "node08"}));

  auto multi_bracket = MongodbClient::InferNodenameListFromNodelist(
      "rack[01-02]-node[01-02]", 4, &err);
  ASSERT_TRUE(multi_bracket.has_value()) << err;
  EXPECT_EQ(*multi_bracket,
            (std::vector<std::string>{"rack01-node01", "rack01-node02",
                                      "rack02-node01", "rack02-node02"}));

  auto mixed = MongodbClient::InferNodenameListFromNodelist(
      "node[01-02,05]-gpu,gpu09", 4, &err);
  ASSERT_TRUE(mixed.has_value()) << err;
  EXPECT_EQ(*mixed, (std::vector<std::string>{"node01-gpu", "node02-gpu",
                                              "node05-gpu", "gpu09"}));

  auto single =
      MongodbClient::InferNodenameListFromNodelist("nodeb02", 1, &err);
  ASSERT_TRUE(single.has_value()) << err;
  EXPECT_EQ(*single, (std::vector<std::string>{"nodeb02"}));
}

TEST(DbSchemaMigrationTest, InferNodenameListRejectsInvalidOrMismatched) {
  std::string err;
  EXPECT_FALSE(MongodbClient::InferNodenameListFromNodelist("node07", 0, &err)
                   .has_value());
  EXPECT_FALSE(
      MongodbClient::InferNodenameListFromNodelist("", 1, &err).has_value());
  EXPECT_FALSE(
      MongodbClient::InferNodenameListFromNodelist("node[07-08]", 1, &err)
          .has_value());
  EXPECT_FALSE(
      MongodbClient::InferNodenameListFromNodelist("node07,node07", 2, &err)
          .has_value());
  EXPECT_FALSE(
      MongodbClient::InferNodenameListFromNodelist("node[07-08", 2, &err)
          .has_value());
}

}  // namespace
