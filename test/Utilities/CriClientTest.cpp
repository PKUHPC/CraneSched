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
}

TEST(CriClientTest, CheckCgroupDriver) {
  class MockCriRuntimeService final : public cri::api::RuntimeService::Service {
   public:
    grpc::Status RuntimeConfig(grpc::ServerContext*,
                               const cri::api::RuntimeConfigRequest*,
                               cri::api::RuntimeConfigResponse* resp) override {
      if (unimplemented)
        return grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "unsupported");
      if (include_linux) resp->mutable_linux()->set_cgroup_driver(driver);
      return grpc::Status::OK;
    }
    bool unimplemented{false};
    bool include_linux{true};
    cri::api::CgroupDriver driver{cri::api::CgroupDriver::CGROUPFS};
  };

  std::string pattern = "/tmp/crane-cri-compat-XXXXXX";
  ASSERT_NE(mkdtemp(pattern.data()), nullptr);
  const std::filesystem::path dir(pattern);
  const auto endpoint = "unix://" + (dir / "cri.sock").string();
  MockCriRuntimeService service;
  grpc::ServerBuilder builder;
  builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
  builder.RegisterService(&service);
  auto server = builder.BuildAndStart();
  ASSERT_NE(server, nullptr);
  absl::Cleanup cleanup = [&] {
    server->Shutdown();
    std::filesystem::remove_all(dir);
  };

  cri::CriClient client;
  client.InitChannelAndStub(endpoint, endpoint);

  EXPECT_TRUE(client.CheckCgroupDriver().has_value());

  service.driver = cri::api::CgroupDriver::SYSTEMD;
  auto err = client.CheckCgroupDriver();
  ASSERT_FALSE(err.has_value());
  EXPECT_NE(err.error().description().find("SYSTEMD"), std::string::npos);

  service.include_linux = false;
  EXPECT_TRUE(client.CheckCgroupDriver().has_value());

  service.unimplemented = true;
  EXPECT_TRUE(client.CheckCgroupDriver().has_value());
}

}  // namespace
