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

TEST(CriClientTest, CheckRuntimeVersion) {
  for (const auto& [name, ver] :
       std::initializer_list<std::pair<const char*, const char*>>{
           {"containerd", "2.0.0"},
           {" Containerd ", "v2.3.2-k3s2"},
           {"cri-o", "1.30.0"},
           {"CRI-O", "1.30.1+build.1"},
           {"CRI-O", "v1.32.1"},
       }) {
    EXPECT_TRUE(cri::CriClient::CheckRuntimeVersion(name, ver).has_value())
        << name << " " << ver;
  }

  for (const auto& [name, ver, substr] :
       std::initializer_list<std::tuple<const char*, const char*, const char*>>{
           {"containerd", "1.7.27", "2.0.0"},
           {"containerd", "2.0.0-rc1", "2.0.0"},
           {"containerd", "v2.0.0+bad/meta", "2.0.0"},
           {"containerd", "2.0.0+{vendor}", "2.0.0"},
           {"containerd{x}", "2.0.0", "unsupported"},
           {"cri-o", "1.29.5", "1.30.0"},
           {"cri-o", "1.30", "1.30.0"},
           {"", "9.9.9", "unsupported"},
           {"docker", "9.9.9", "unsupported"},
       }) {
    auto err = cri::CriClient::CheckRuntimeVersion(name, ver);
    ASSERT_FALSE(err.has_value()) << name << " " << ver;
    EXPECT_NE(err.error().description().find(substr), std::string::npos)
        << name << " " << ver;
  }
}

TEST(CriClientTest, EnforcesRuntimeCompatibilityAndTrustedLabels) {
  class MockCriRuntimeService final : public cri::api::RuntimeService::Service {
   public:
    grpc::Status Version(grpc::ServerContext*, const cri::api::VersionRequest*,
                         cri::api::VersionResponse* resp) override {
      if (!version_status.ok()) return version_status;
      resp->set_runtime_name(runtime_name);
      resp->set_runtime_version(runtime_version);
      resp->set_runtime_api_version("v1");
      return grpc::Status::OK;
    }

    grpc::Status RuntimeConfig(grpc::ServerContext*,
                               const cri::api::RuntimeConfigRequest*,
                               cri::api::RuntimeConfigResponse* resp) override {
      if (!status.ok()) return status;
      if (include_linux) resp->mutable_linux()->set_cgroup_driver(driver);
      return grpc::Status::OK;
    }

    grpc::Status RunPodSandbox(grpc::ServerContext*,
                               const cri::api::RunPodSandboxRequest* req,
                               cri::api::RunPodSandboxResponse* resp) override {
      last_pod_config = req->config();
      resp->set_pod_sandbox_id(pod_sandbox_id);
      return grpc::Status::OK;
    }

    grpc::Status CreateContainer(
        grpc::ServerContext*, const cri::api::CreateContainerRequest* req,
        cri::api::CreateContainerResponse* resp) override {
      last_container_config = req->config();
      resp->set_container_id("ctr-123");
      return grpc::Status::OK;
    }

    grpc::Status PodSandboxStatus(
        grpc::ServerContext*, const cri::api::PodSandboxStatusRequest*,
        cri::api::PodSandboxStatusResponse*) override {
      return pod_status_rpc_status;
    }

    grpc::Status ListPodSandbox(grpc::ServerContext*,
                                const cri::api::ListPodSandboxRequest*,
                                cri::api::ListPodSandboxResponse*) override {
      return list_pods_rpc_status;
    }

    grpc::Status ListContainers(
        grpc::ServerContext*, const cri::api::ListContainersRequest*,
        cri::api::ListContainersResponse* resp) override {
      if (!list_containers_rpc_status.ok()) return list_containers_rpc_status;
      for (const auto& c : containers) {
        *resp->add_containers() = c;
      }
      return grpc::Status::OK;
    }

    grpc::Status version_status{grpc::Status::OK};
    std::string runtime_name{"containerd"};
    std::string runtime_version{"2.3.2"};
    grpc::Status status{grpc::Status::OK};
    grpc::Status pod_status_rpc_status{grpc::Status::OK};
    grpc::Status list_pods_rpc_status{grpc::Status::OK};
    grpc::Status list_containers_rpc_status{grpc::Status::OK};
    std::vector<cri::api::Container> containers;
    bool include_linux{true};
    cri::api::CgroupDriver driver{cri::api::CgroupDriver::CGROUPFS};
    std::string pod_sandbox_id{"pod-123"};
    cri::api::PodSandboxConfig last_pod_config;
    cri::api::ContainerConfig last_container_config;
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

  EXPECT_TRUE(client.CheckRuntimeCompatibility().has_value());
  service.runtime_name = "cri-o";
  service.runtime_version = "1.30.0";
  EXPECT_TRUE(client.CheckRuntimeCompatibility().has_value());
  service.runtime_name = "containerd";
  service.runtime_version = "1.7.27";
  EXPECT_FALSE(client.CheckRuntimeCompatibility().has_value());
  service.runtime_version = "2.3.2";

  service.version_status = grpc::Status(grpc::StatusCode::UNAVAILABLE,
                                        "version unavailable {vendor}");
  auto ver_rpc_err = client.CheckRuntimeCompatibility();
  ASSERT_FALSE(ver_rpc_err.has_value());
  EXPECT_NE(
      ver_rpc_err.error().description().find("version unavailable {vendor}"),
      std::string::npos);
  service.version_status = grpc::Status::OK;

  service.driver = cri::api::CgroupDriver::SYSTEMD;
  auto err = client.CheckRuntimeCompatibility();
  ASSERT_FALSE(err.has_value());
  EXPECT_NE(err.error().description().find("SYSTEMD"), std::string::npos);

  service.driver = static_cast<cri::api::CgroupDriver>(99);
  auto unknown_err = client.CheckCgroupDriver();
  ASSERT_FALSE(unknown_err.has_value());
  EXPECT_NE(unknown_err.error().description().find("'99'"), std::string::npos);

  service.include_linux = false;
  auto omitted_err = client.CheckCgroupDriver();
  ASSERT_FALSE(omitted_err.has_value());
  EXPECT_NE(omitted_err.error().description().find("omitted Linux"),
            std::string::npos);

  service.status = grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "unsupported");
  auto unimpl_err = client.CheckCgroupDriver();
  ASSERT_FALSE(unimpl_err.has_value());
  EXPECT_NE(unimpl_err.error().description().find("RuntimeConfig"),
            std::string::npos);

  service.status = grpc::Status(grpc::StatusCode::UNAVAILABLE,
                                "runtime unavailable {vendor}");
  auto rpc_err = client.CheckCgroupDriver();
  ASSERT_FALSE(rpc_err.has_value());
  EXPECT_NE(rpc_err.error().description().find("runtime unavailable {vendor}"),
            std::string::npos);

  // InjectConfig_ must overwrite any caller-supplied cranesched label.
  cri::api::PodSandboxConfig pod_cfg;
  (*pod_cfg.mutable_labels())[std::string(cri::kCriDefaultLabel)] = "false";
  pod_cfg.mutable_metadata()->set_namespace_("evil");
  service.pod_sandbox_id.clear();
  auto empty_pod_err = client.RunPodSandbox(&pod_cfg);
  ASSERT_FALSE(empty_pod_err.has_value());
  EXPECT_NE(empty_pod_err.error().description().find("empty pod_sandbox_id"),
            std::string::npos);

  service.pod_sandbox_id = "pod-123";
  ASSERT_TRUE(client.RunPodSandbox(&pod_cfg).has_value());
  EXPECT_EQ(service.last_pod_config.metadata().namespace_(),
            cri::kCriDefaultPodNamespace);
  EXPECT_EQ(
      service.last_pod_config.labels().at(std::string(cri::kCriDefaultLabel)),
      "true");

  cri::api::ContainerConfig ctr_cfg;
  (*ctr_cfg.mutable_labels())[std::string(cri::kCriDefaultLabel)] = "false";
  ASSERT_TRUE(client.CreateContainer("pod-123", pod_cfg, &ctr_cfg).has_value());
  EXPECT_EQ(service.last_container_config.labels().at(
                std::string(cri::kCriDefaultLabel)),
            "true");

  service.pod_status_rpc_status = grpc::Status(grpc::StatusCode::UNAVAILABLE,
                                               "status unavailable {vendor}");
  auto status_rpc_err = client.GetPodSandboxStatus("pod-123");
  ASSERT_FALSE(status_rpc_err.has_value());
  EXPECT_NE(
      status_rpc_err.error().description().find("status unavailable {vendor}"),
      std::string::npos);

  service.list_pods_rpc_status =
      grpc::Status(grpc::StatusCode::UNAVAILABLE, "list unavailable {vendor}");
  auto list_rpc_err = client.ListPodSandbox();
  ASSERT_FALSE(list_rpc_err.has_value());
  EXPECT_NE(
      list_rpc_err.error().description().find("list unavailable {vendor}"),
      std::string::npos);
  auto list_label_rpc_err = client.GetPodSandboxId({{"job_id", "42"}});
  ASSERT_FALSE(list_label_rpc_err.has_value());
  EXPECT_NE(list_label_rpc_err.error().description().find(
                "list unavailable {vendor}"),
            std::string::npos);

  // GetContainerId must gate on CONTAINER_RUNNING and distinguish not-ready,
  // exited, and CRI/duplicate lookup failures.
  service.containers.clear();
  auto empty_ctr = client.GetContainerId({{"job_id", "42"}});
  ASSERT_FALSE(empty_ctr.has_value());
  EXPECT_EQ(empty_ctr.error().code(),
            CraneErrCode::ERR_CRI_CONTAINER_NOT_READY);

  cri::api::Container ctr;
  ctr.set_id("ctr-{1}");
  ctr.set_state(cri::api::CONTAINER_CREATED);
  service.containers = {ctr};
  auto created_ctr = client.GetContainerId({{"job_id", "42"}});
  ASSERT_FALSE(created_ctr.has_value());
  EXPECT_EQ(created_ctr.error().code(),
            CraneErrCode::ERR_CRI_CONTAINER_NOT_READY);
  EXPECT_NE(created_ctr.error().description().find("ctr-{1}"),
            std::string::npos);

  ctr.set_state(cri::api::CONTAINER_RUNNING);
  service.containers = {ctr};
  auto running_ctr = client.GetContainerId({{"job_id", "42"}});
  ASSERT_TRUE(running_ctr.has_value());
  EXPECT_EQ(running_ctr.value(), "ctr-{1}");

  ctr.set_state(cri::api::CONTAINER_EXITED);
  service.containers = {ctr};
  auto exited_ctr = client.GetContainerId({{"job_id", "42"}});
  ASSERT_FALSE(exited_ctr.has_value());
  EXPECT_EQ(exited_ctr.error().code(), CraneErrCode::ERR_CRI_CONTAINER_EXITED);
  EXPECT_NE(exited_ctr.error().description().find("ctr-{1}"),
            std::string::npos);

  ctr.set_state(cri::api::CONTAINER_UNKNOWN);
  service.containers = {ctr};
  auto unknown_ctr = client.GetContainerId({{"job_id", "42"}});
  ASSERT_FALSE(unknown_ctr.has_value());
  EXPECT_EQ(unknown_ctr.error().code(), CraneErrCode::ERR_CRI_GENERIC);
  EXPECT_NE(unknown_ctr.error().description().find("ctr-{1}"),
            std::string::npos);

  ctr.set_state(cri::api::CONTAINER_RUNNING);
  cri::api::Container ctr2 = ctr;
  ctr2.set_id("ctr-2");
  service.containers = {ctr, ctr2};
  auto dup_ctr = client.GetContainerId({{"job_id", "42"}});
  ASSERT_FALSE(dup_ctr.has_value());
  EXPECT_EQ(dup_ctr.error().code(), CraneErrCode::ERR_CRI_GENERIC);

  service.list_containers_rpc_status =
      grpc::Status(grpc::StatusCode::UNAVAILABLE, "cri down {vendor}");
  auto rpc_ctr_err = client.GetContainerId({{"job_id", "42"}});
  ASSERT_FALSE(rpc_ctr_err.has_value());
  EXPECT_EQ(rpc_ctr_err.error().code(), CraneErrCode::ERR_CRI_GENERIC);
  EXPECT_NE(rpc_ctr_err.error().description().find("cri down {vendor}"),
            std::string::npos);
}

}  // namespace
