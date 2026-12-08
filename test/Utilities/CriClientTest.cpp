// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "crane/CriClient.h"
// CRI signal enums must be included before system signal macros.

#include <absl/cleanup/cleanup.h>
#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <string>

namespace {

TEST(CriClientTest, IsCgroupDriverSupported) {
  EXPECT_TRUE(cri::CriClient::IsCgroupDriverSupported(
      cri::api::CgroupDriver::CGROUPFS));
  EXPECT_FALSE(
      cri::CriClient::IsCgroupDriverSupported(cri::api::CgroupDriver::SYSTEMD));
  EXPECT_FALSE(cri::CriClient::IsCgroupDriverSupported(
      static_cast<cri::api::CgroupDriver>(99)));
}

TEST(CriClientTest, CheckCgroupDriver) {
  class MockCriRuntimeService final : public cri::api::RuntimeService::Service {
   public:
    grpc::Status RuntimeConfig(grpc::ServerContext*,
                               const cri::api::RuntimeConfigRequest*,
                               cri::api::RuntimeConfigResponse* resp) override {
      if (!status.ok()) return status;
      if (include_linux) resp->mutable_linux()->set_cgroup_driver(driver);
      return grpc::Status::OK;
    }
    grpc::Status status{grpc::Status::OK};
    bool include_linux{true};
    cri::api::CgroupDriver driver{cri::api::CgroupDriver::CGROUPFS};
  };

  std::string pattern = "/tmp/crane-cri-compat-XXXXXX";
  ASSERT_NE(mkdtemp(pattern.data()), nullptr);
  const std::filesystem::path dir(pattern);
  absl::Cleanup dir_cleanup = [&] { std::filesystem::remove_all(dir); };
  const auto endpoint = "unix://" + (dir / "cri.sock").string();
  MockCriRuntimeService service;
  grpc::ServerBuilder builder;
  builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
  builder.RegisterService(&service);
  auto server = builder.BuildAndStart();
  ASSERT_NE(server, nullptr);
  absl::Cleanup server_cleanup = [&] { server->Shutdown(); };

  cri::CriClient client;
  client.InitChannelAndStub(endpoint, endpoint);

  EXPECT_TRUE(client.CheckCgroupDriver().has_value());

  service.driver = cri::api::CgroupDriver::SYSTEMD;
  auto err = client.CheckCgroupDriver();
  ASSERT_FALSE(err.has_value());
  EXPECT_NE(err.error().description().find("SYSTEMD"), std::string::npos);

  service.driver = static_cast<cri::api::CgroupDriver>(99);
  auto unknown_err = client.CheckCgroupDriver();
  ASSERT_FALSE(unknown_err.has_value());
  EXPECT_NE(unknown_err.error().description().find("'99'"), std::string::npos);

  service.include_linux = false;
  EXPECT_TRUE(client.CheckCgroupDriver().has_value());

  service.status = grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "unsupported");
  EXPECT_TRUE(client.CheckCgroupDriver().has_value());

  service.status =
      grpc::Status(grpc::StatusCode::UNAVAILABLE, "runtime unavailable");
  auto rpc_err = client.CheckCgroupDriver();
  ASSERT_FALSE(rpc_err.has_value());
  EXPECT_NE(rpc_err.error().description().find("runtime unavailable"),
            std::string::npos);
}

}  // namespace
