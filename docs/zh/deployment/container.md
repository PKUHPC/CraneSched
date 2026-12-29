# 容器功能部署

本指南说明如何在鹤思集群中启用和配置容器功能，允许用户通过 CRI（容器运行时接口）在集群中运行容器化作业。

## 环境准备

### 容器运行时

鹤思通过 CRI 接口与容器运行时交互，以 **containerd** 为主推支持运行时，同时提供 **CRI-O** 的次选/实验支持。

!!! warning "宿主机 Cgroup、运行时版本与 Cgroup 驱动要求"
    - **宿主机 cgroup**：**仅支持 cgroup v2（统一层级）**。容器功能不支持 cgroup v1 或混合模式宿主机；启用 `Container.Enabled = true` 时，`craned` 在非 cgroup v2 节点上会直接拒绝启动。
    - **CRI API 与 cgroup 驱动**：容器运行时必须支持 **CRI v1 API**，并在 CRI `RuntimeConfig` 中明确报告 **`cgroupfs`** 驱动（containerd 配置 `SystemdCgroup = false`；CRI-O 配置 `cgroup_manager = "cgroupfs"` 与 `conmon_cgroup = "pod"`），以确保容器归入鹤思管理的作业 cgroup（`/crane/`）。
    - **运行时版本**：**containerd 要求 ≥ 2.0.0**（推荐 **2.3 LTS** 或更新的 LTS 系列；1.7 已 EOL 且不再支持）；实验支持的 **CRI-O 要求 ≥ 1.30.0**（推荐 1.32+）。其他未声明支持的 CRI 运行时会在启动阶段被拒绝。

#### 安装容器运行时

=== "containerd（推荐）"

    我们推荐您参阅 [containerd 官方安装指南](https://github.com/containerd/containerd/blob/main/docs/getting-started.md) 以获取最新的安装步骤（推荐安装 **2.3 LTS** 或更新的 LTS 系列，最低要求 **2.0.0**）。

    部分 Linux 发行版可通过包管理器直接安装 containerd，但可能版本较旧，以下命令仅供参考：

    ```bash
    # Rocky Linux 9 / RHEL 9
    dnf install -y containerd
    systemctl enable --now containerd

    # Debian / Ubuntu
    apt install -y containerd
    systemctl enable --now containerd
    ```

=== "CRI-O（实验支持）"

    我们推荐您参阅 [CRI-O 官方安装指南](https://github.com/cri-o/cri-o/blob/main/install.md) 以获取最新的安装步骤（最低要求 **1.30.0**，推荐 **1.32+**）。

    部分 Linux 发行版可通过包管理器直接安装 CRI-O，但可能版本较旧，以下命令仅供参考：

    ```bash
    # Rocky Linux 9 / RHEL 9
    dnf install -y cri-o
    systemctl enable --now crio

    # Debian / Ubuntu
    apt install -y cri-o
    systemctl enable --now crio
    ```

#### 启用 CRI 支持

容器运行时通过 UNIX 套接字暴露接口，大部分容器运行时在默认配置下已经启用 CRI 服务：

| 运行时 | 支持等级 | 最低 / 推荐版本 | 默认套接字路径 |
|:-------|:---------|:----------------|:---------------|
| containerd | 主推支持（推荐） | `≥ 2.0.0` / `2.3 LTS`（或更新 LTS） | `/run/containerd/containerd.sock` |
| CRI-O | 次选（实验支持） | `≥ 1.30.0` / `1.32+` | `/run/crio/crio.sock` |

使用 crictl 工具检查 CRI 接口状态：

=== "containerd"

    ```bash
    crictl --runtime-endpoint unix:///run/containerd/containerd.sock version
    ```

=== "CRI-O（实验支持）"

    ```bash
    crictl --runtime-endpoint unix:///run/crio/crio.sock version
    ```

预期输出（以 containerd 为例）：

```
Version:  0.1.0
RuntimeName:  containerd
RuntimeVersion:  2.3.2
RuntimeApiVersion:  v1
```

如果出现错误，请按容器运行时的配置文档启用 CRI 支持。

#### 配置 Cgroup 驱动

运行容器作业的计算节点必须启用**宿主机 cgroup v2**，且容器运行时必须配置为 **`cgroupfs` 驱动**，以确保容器归入鹤思管理的作业 cgroup（`/crane/`）。

启用 `Container.Enabled = true` 时，`craned` 会在启动阶段强制校验以下三项，任一项不满足都会拒绝启动：

1. 宿主机 cgroup 版本必须为 **cgroup v2**（`CGROUP_V2`）。
2. 运行时名称与版本满足要求（`containerd ≥ 2.0.0`，或实验支持的 `cri-o ≥ 1.30.0`）。
3. 运行时必须实现 CRI `RuntimeConfig` 并明确返回 **`CGROUPFS`**（返回 `systemd`、省略 Linux 配置或返回 `UNIMPLEMENTED` 均会启动失败）。

=== "containerd 2.x"

    使用 containerd `config.toml` 的 `version = 3` 格式，在 `/etc/containerd/config.toml` 中确认 `SystemdCgroup = false`：

    ```toml
    version = 3

    [plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.runc.options]
      SystemdCgroup = false
    ```

    修改后重启 `containerd` 服务。

=== "CRI-O（实验支持）"

    在 `/etc/crio/crio.conf.d/10-cgroupfs.conf` 中同时设置 `cgroup_manager` 与 `conmon_cgroup`：

    ```toml
    [crio.runtime]
    cgroup_manager = "cgroupfs"
    conmon_cgroup = "pod"
    ```

    修改后重启 `crio` 服务。

#### 启用远程连接

鹤思系统允许用户在集群任意节点上连接到本用户正在运行的容器作业。因此，需配置容器运行时允许来自本集群其他节点的远程连接。

!!! warning
    启用远程连接可能带来安全风险。建议通过防火墙和 TLS 证书限制访问。

=== "containerd 2.x"
    生成 containerd 2.x（`version = 3`）默认配置（如当前无配置）：

    ```bash
    containerd config default
    ```

    在 `/etc/containerd/config.toml` 中找到或修改以下部分（containerd 2.x 的 `version = 3` 配置中，runtime 与 CDI 选项位于 `io.containerd.cri.v1.runtime`，而 streaming 服务与 TLS 证书选项仍位于 `io.containerd.grpc.v1.cri`）：

    ```toml
    version = 3

    [plugins.'io.containerd.grpc.v1.cri']
      stream_server_address = '0.0.0.0' # 修改为集群内可访问的地址
      enable_tls_streaming = false      # 根据需要启用 TLS

      # 根据情况配置 TLS 证书路径
      [plugins.'io.containerd.grpc.v1.cri'.x509_key_pair_streaming]
        tls_cert_file = ''
        tls_key_file = ''
    ```

    配置完毕后，请重启 containerd 服务。

    请参考 [Containerd 配置指南](https://github.com/containerd/containerd/blob/main/docs/cri/config.md) 获取更多细节。

=== "CRI-O（实验支持）"
    此部分内容待补充。


#### 启用 GPU 支持

!!! note
    仅在集群节点配置 GPU/NPU 资源时，才需启用此功能。该功能依赖容器运行时和来自硬件厂商的插件支持。
    
    除此之外，您也可以使用鹤思的 “容器设备接口” 功能将 GPU/NPU/RDMA 网卡 等各种类型的设备注入容器。

=== "NVIDIA GPU"

    请参阅 [NVIDIA Container Toolkit 安装指南](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html) 安装 NVIDIA Container Toolkit。
    
    安装完成后，请参考上述文档中 “Configuring containerd” 或 “Configuring CRI-O” 部分启用 GPU 支持。

=== "华为昇腾 NPU"
    
    请参阅 [MindCluster - 容器化支持特性指南](https://www.hiascend.com/document/detail/zh/mindcluster/72rc1/clustersched/dlug/dlruntime_ug_002.html) 安装昇腾 NPU 容器运行时插件。

    安装完成后，请参考 [在 Containerd 客户端中使用](https://www.hiascend.com/document/detail/zh/mindcluster/72rc1/clustersched/dlug/dlruntime_ug_006.html) 教程启用 NPU 支持。


=== "AMD GPU"

    请参阅 [AMD Container Toolkit 安装指南](https://instinct.docs.amd.com/projects/container-toolkit/en/latest/index.html) 安装 AMD Container Toolkit。

    **注意：** 鹤思对 AMD GPU 的容器支持情况尚在测试和评估中。

### 容器网络插件

鹤思系统通过调用容器网络接口（CNI），实现容器网络隔离与通信。请根据所选容器运行时安装恰当的 CNI 插件。

为了灵活地适配现有的 CNI 插件，鹤思提供了一组 **鹤思 CNI 套件**，目前包括：

- **Meta CNI**：连接鹤思系统与其他 CNI 插件的桥梁，负责传递作业信息给 CNI 插件。
- **DNS CNI (dns-register)**：在容器创建时向 CoreDNS 注册容器的 FQDN 和 IP，实现集群内容器通过 hostname 互相访问。

在实际部署中，您可以根据需求选择兼容的第三方 CNI 插件，搭配鹤思 CNI 套件实现容器网络功能。

当前通过兼容性测试的第三方 CNI 插件有：**Calico**。因此，我们推荐您按照以下教程部署 Meta CNI + DNS CNI + Calico 实现鹤思容器网络功能。

#### 鹤思 CNI 套件

在 CraneSched 根目录下，执行 `make -C go tool` 可构建鹤思 CNI 套件中的插件，编译后的产物在 `go/build/tool/` 下。

以下是鹤思 CNI 套件中各组件的功能说明：

=== "Meta CNI"
    鹤思 Meta CNI 本身不进行网络配置，仅作为桥梁连接鹤思系统与实际的 CNI 插件。Meta CNI 是鹤思系统中所有 CNI 的统一入口，其他 CNI 插件由 Meta CNI 负责编排、调用。不同的集群、不同的插件，需要不同的 Meta CNI 配置。

    请参阅 [Meta CNI README](https://github.com/PKUHPC/CraneSched/blob/master/go/tool/meta-cni/README.md) 了解完整的配置说明与示例。

=== "DNS CNI"
    鹤思 DNS CNI 插件（dns-register）负责在容器创建时，将容器的 FQDN 和 IP 注册到 etcd，供 CoreDNS 查询。

    使用 dns-register 前，您需要部署 [CoreDNS + etcd 插件](https://coredns.io/plugins/etcd/)，并确保 CoreDNS Corefile 中的 etcd `path` 设置为 `/coredns`（dns-register 写入记录的前缀）。

    请参阅 [dns-register README](https://github.com/PKUHPC/CraneSched/blob/master/go/tool/dns-register/README.md) 了解完整的配置说明。

#### 示例：Calico

!!! warning
    此部分文档尚在完善中，后续将补充更多细节。

**[Calico](https://github.com/projectcalico/calico)** 是一个流行的容器网络插件，支持网络策略和高性能网络通信。鹤思已完成对 Calico 的兼容性测试。

以下是 Meta CNI + Calico + dns-register + Port Mapping + Bandwidth 配置，请将其写入 `/etc/cni/net.d/00-crane-calico.conf`。如没有更优先的配置文件，该配置将在下一次启动容器时生效。

??? "示例配置"
    参见 [实例配置文件](https://github.com/PKUHPC/CraneSched/blob/master/etc/cni/00-crane-calico.conf)。

    该配置文件中部分内容和实际集群部署相关，请根据实际情况调整。

#### 示例：RDMA VF 网络

对于 RDMA VF 这类既需要设备注入，又需要网络接口配置的资源，需要将
**CDI** 与 **Meta CNI** 配合使用：

- CDI 负责把 `uverbs`、`rdma_cm` 等设备节点注入容器
- Meta CNI 负责把分配到的 VF 网卡移动到容器网络命名空间，并创建 `rdma0`、`rdma1` 等接口

请参考下文 CDI 相关内容，配置好
`DeviceCDIRegex` 或 `DeviceCDIList`。然后在 `/etc/crane/config.yaml` 中补充
`DeviceCniPipeline` 字段，并提供对应的 Meta CNI 配置。

??? "GRES 配置示例（/etc/crane/config.yaml）"
    下面的示例是在“配置 GRES 使用 CDI”基础上增加了 `DeviceCniPipeline: rdma`
    字段后的写法：

    ```yaml
    Nodes:
      - name: "node01"
        gres:
          - name: rdma
            type: cx5vf
            DeviceCniPipeline: rdma
            DeviceFileList:
              - /dev/infiniband/uverbs3,/dev/infiniband/umad3,/dev/infiniband/rdma_cm
              - /dev/infiniband/uverbs4,/dev/infiniband/umad4,/dev/infiniband/rdma_cm
            DeviceCDIList:
              - rdma/pci-0000-17-00-2=0000:17:00.2
              - rdma/pci-0000-17-00-3=0000:17:00.3
    ```

    这里各字段的作用分别是：

    - `DeviceFileList`：声明需要注入容器的 RDMA 设备文件
    - `DeviceCDIList`：为这些设备文件提供 CDI 完全限定名称
    - `DeviceCniPipeline`：声明这些 GRES 设备还需要交给 Meta CNI 进行网络配置

    `DeviceCniPipeline` 的值必须与 Meta CNI 配置中对应网络管线的 `name` 保持一致。

??? "Meta CNI 配置示例"
    RDMA VF 网络示例配置可参考：
    [etc/cni/00-crane-calico-sriov.conf](https://github.com/PKUHPC/CraneSched/blob/master/etc/cni/00-crane-calico-sriov.conf)。

    该示例中包含两类网络：

    - `ethernet`：容器的基础网络接口，一般用于普通 IP 通信
    - `rdma`：RDMA VF 专用网络接口，按作业实际分配的 GRES 数量动态创建

    其中与 RDMA VF 相关的关键点如下：

    - `name: rdma`：必须与 `DeviceCniPipeline: rdma` 一致
    - `ifNamePrefix: rdma`：生成的容器内接口名形如 `rdma0`、`rdma1`
    - `conf.deviceID: "{{.Gres.Device}}"`：在 `sriov` 代理插件的 `conf` 中以字符串形式嵌入 Go `text/template` 表达式。Meta CNI 会在运行时针对每个模板管线实例渲染该字段，将当前实例分配到的 CDI 设备标识替换进去，再调用 `sriov` 插件。

如果您只需要将 RDMA 设备文件注入容器，而不需要在容器内创建独立 RDMA 网络接口，
则无需配置 `DeviceCniPipeline`。

### 容器设备接口

除了上述厂商提供的运行时 Hook 方式，鹤思还支持通过 **容器设备接口（Container Device Interface, CDI）** 标准将设备注入容器。CDI 是一种与厂商无关的设备注入规范，使用 JSON 规范文件（CDI Spec）描述设备及其注入所需的设备节点、挂载和环境变量。特别适用于以下场景：

- RDMA/InfiniBand 等非 GPU 设备
- 一个物理设备对应多个设备文件节点的场景
- 需要向容器注入额外挂载或环境变量的设备

容器运行时在创建容器时读取 CDI Spec，按照规范将设备自动注入容器。鹤思在提交容器作业时，会将分配到的设备对应的 CDI 完全限定名称（Fully Qualified Device Name）通过 CRI 接口传递给容器运行时，运行时据此完成设备注入。

#### 启用 CDI 支持

=== "containerd 2.x"

    编辑 `/etc/containerd/config.toml`（`version = 3`），启用 CDI 并配置 CDI Spec 目录：

    ```toml
    version = 3

    [plugins.'io.containerd.cri.v1.runtime']
      enable_cdi = true
      cdi_spec_dirs = ["/etc/cdi", "/var/run/cdi"]
    ```

    配置完毕后，重启 containerd 服务：

    ```bash
    systemctl restart containerd
    ```

=== "CRI-O（实验支持）"

    CRI-O 自 v1.23 起默认启用 CDI 支持，无需额外配置。CDI Spec 默认搜索 `/etc/cdi` 和 `/var/run/cdi` 目录。

#### 生成 CDI 配置

CDI Spec 文件为 JSON 格式，放置在 `/etc/cdi/` 目录下。不同硬件厂商有不同的生成工具。例如：

| 设备类型 | 生成工具 | 参考文档 |
|:--------|:--------|:--------|
| NVIDIA GPU | `nvidia-ctk cdi generate` | [NVIDIA CDI 文档](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/cdi-support.html) |
| RDMA/InfiniBand | `rdma-cdi` 或手动编写 | [RDMA 网卡 CDI 生成工具](https://github.com/Nativu5/rdma-cdi) |

使用工具生成配置后，可使用以下命令验证：

```bash
# 直接查看 spec 文件目录
ls /etc/cdi/
```

#### 配置 GRES 使用 CDI

在 `/etc/crane/config.yaml` 的 Gres 配置中，通过 `DeviceCDIRegex` 或 `DeviceCDIList` 字段为每个设备指定 CDI 完全限定名称。CDI 名称与设备文件（DeviceFileRegex / DeviceFileList）按顺序一一对应。

??? "示例配置"
    ```yaml
    Nodes:
    - name: "node01"
        cpu: 64
        memory: 256G
        gres:
        - name: rdma
            type: cx5vf
            DeviceFileList:
            - /dev/infiniband/uverbs3,/dev/infiniband/rdma_cm
            - /dev/infiniband/uverbs4,/dev/infiniband/rdma_cm
            DeviceCDIList:
            - rdma/mlx5_3=0000:17:00.2
            - rdma/mlx5_4=0000:17:00.3
    ```

完整的 Gres 配置说明请参见 [集群配置 - Gres 配置](./configuration/config.md#gres配置)。


### 高级特性

鹤思容器功能具备一些高级特性，需要额外配置：

- **Fake Root (User Namespace)**: 通过用户命名空间实现容器内“假 root”权限隔离，需配置 **SubID**。若宿主机内核不支持 `overlayfs` ID Mapped Mounts，需在 containerd 中启用 **`slow_chown`**；如需挂载宿主机目录且其底层文件系统不支持 ID Mapped Mounts，则需安装 **BindFs**。

#### SubID

!!! note
    鹤思系统支持自动管理 SubUID/SubGID 范围（“Managed” 模式）。如需自行管理 SubID，请按以下说明操作。

“Managed” 模式下，鹤思按配置的映射表管理 `/etc/subuid` 和 `/etc/subgid`。每条映射都描述一个主机 UID/GID 区间 `[Id, Id + IdCount)`，以及与之对应的 SubID 起点 `SubIdStart` 和每个账号分配的切片大小 `SubIdSize`。UID 和 GID 需分别配置，且各自的映射区间不得重叠。所有可能使用用户命名空间的 UID/主 GID 都必须被这些映射覆盖，否则容器会在启动时报错。

“Unmanaged” 模式下，鹤思仅通过 `shadow-utils` 的 API 获取系统中的 SubID 信息。因此，管理员必须确保集群内所有节点上的用户具有一致的、不冲突的 SubID 范围。管理员可以手动填写 `/etc/subuid` 和 `/etc/subgid` 文件，或通过 LDAP 服务器集中管理。

部分系统可通过 sssd 服务从 LDAP 服务器获取 SubID 信息。请参考 FreeIPA、OpenLDAP 等解决方案的文档进行配置。

要切换 SubID 管理模式，或配置 Managed 模式使用的显式映射，请参见下文的[容器配置说明](#容器配置说明)部分。

#### Containerd OverlayFS (slow_chown)

!!! note
    `slow_chown` 与下文的 `BindFs` 解决的是两类不同层的限制，互不替代：

    - **`slow_chown = true`**：解决**容器镜像 rootfs（`overlayfs`）** 在低版本内核上不支持 ID Mapped Mounts 的问题。
    - **`BindFs`**：解决**宿主机挂载卷目录**（如 NFS 等底层文件系统）不支持 ID Mapped Mounts 的问题。

!!! warning
    开启 `slow_chown = true` 后，containerd 会通过对镜像层递归执行 `chown` 来回退实现 UID/GID 映射，会显著增加容器首次启动延迟和磁盘 I/O 与存储开销。**仅在宿主机内核不支持 `overlayfs` ID Mapped Mounts 时启用。**

使用 containerd 且启用 `--userns`（Fake Root）运行容器时，如果宿主机内核不支持 `overlayfs` ID Mapped Mounts（Linux 上游从 5.19 起原生支持；典型如 RHEL/Rocky Linux 9.3 默认 `5.14` 内核，具体以节点内核和 containerd 实际报错为准），containerd 2.x 的 `overlayfs` snapshotter 会拒绝创建容器并报错：

```text
snapshotter "overlayfs" doesn't support idmap mounts on this host, configure `slow_chown` to allow a slower and expensive fallback
```

此时可在计算节点的 `/etc/containerd/config.toml`（`version = 3`）中启用 `slow_chown`：

```toml
version = 3

[plugins.'io.containerd.snapshotter.v1.overlayfs']
  slow_chown = true
```

修改后重启 `containerd` 服务使配置生效：

```bash
systemctl restart containerd
```

#### BindFs

!!! note
    仅在需要使用用户命名空间（`--userns`, 即 “Fake Root”）运行容器，且欲挂载目录的底层文件系统不支持 ID Mapped Mounts 时，才需要安装 BindFs。

!!! warning
    由于 BindFs 基于 FUSE，可引入性能开销，建议仅在必要时启用。

[BindFs](https://bindfs.org/) 是一个基于 FUSE 的文件系统工具，用于在不支持 ID Mapped Mounts 的文件系统上实现真实用户 ID 和容器内用户 ID 的映射。可按照以下命令安装：

=== "RHEL/Fedora/CentOS"

    ```bash
    dnf install -y bindfs fuse3
    ```

=== "Debian / Ubuntu"
   
    ```bash
    apt install -y bindfs fuse3
    ```

完成安装后，请参照下文的[容器配置说明](#容器配置说明)部分启用 BindFs 功能。

## 部署步骤

### 修改配置文件

编辑 `/etc/crane/config.yaml`，添加以下容器配置：

!!! note
    完整的容器配置选项请参见[容器配置说明](#容器配置说明)。

```yaml
Container:
  Enabled: true
  RuntimeEndpoint: /run/containerd/containerd.sock
  ImageEndpoint: /run/containerd/containerd.sock
  Dns:
    ClusterDomain: "cluster.local"
    Servers: ["127.0.0.1"]
    Searches: []
    Options: []
```

修改配置文件后，保存并将其分发至各节点。

### 重启鹤思服务

重启在所有节点上的鹤思服务以应用新配置：

```bash
pdsh -w crane01 "systemctl restart cranectld"
pdsh -w crane[02-04] "systemctl restart craned"
```

### 验证容器功能

在任意可提交作业的节点上运行测试容器：

```bash
# 提交简单容器作业
ccon run -p CPU alpine:latest -- echo "Hello from container"

# 查看作业状态
ccon ps -a
```

## 容器配置说明

在 `/etc/crane/config.yaml` 中配置容器相关选项。以下是完整配置示例及字段说明：

```yaml
Container:
  # 启用容器功能
  Enabled: true
  
  # CRI 运行时服务套接字
  RuntimeEndpoint: /run/containerd/containerd.sock
  
  # CRI 镜像服务套接字（通常与 RuntimeEndpoint 相同）
  ImageEndpoint: /run/containerd/containerd.sock

  # 普通 CRI 请求超时时间，单位：秒
  CriRequestTimeout: 120

  # 镜像拉取超时时间，单位：秒
  ImagePullingTimeout: 600

  # DNS 配置
  Dns:
    ClusterDomain: "cluster.local"
    Servers: ["127.0.0.1"]
    Searches: []
    Options: []

  # SubUID/SubGID 配置
  SubId:
    Managed: true
    UidMappings:
      - { Id: 0, IdCount: 2000, SubIdStart: 100000, SubIdSize: 65536 }
    GidMappings:
      - { Id: 0, IdCount: 2000, SubIdStart: 100000, SubIdSize: 65536 }
  
  # BindFs 配置（可选，用于用户命名空间映射）
  BindFs:
    Enabled: false
    BindfsBinary: /usr/bin/bindfs
    FusermountBinary: /usr/bin/fusermount3
    MountBaseDir: /mnt/crane
```

### 核心配置

| 字段 | 类型 | 默认值 | 说明 |
|:-----|:-----|:-------|:-----|
| `Enabled` | bool | `false` | 是否启用容器功能。设为 `true` 以启用 |
| `RuntimeEndpoint` | string | — | **必填**。CRI 运行时服务的 Unix 套接字路径，用于容器生命周期管理（创建、启动、停止等） |
| `ImageEndpoint` | string | 同 `RuntimeEndpoint` | CRI 镜像服务的 Unix 套接字路径，用于镜像拉取与管理。大多数情况下与 `RuntimeEndpoint` 相同 |
| `CriRequestTimeout` | integer | `120` | 普通 CRI 请求超时时间，单位为秒。容器事件流使用独立的重连间隔 |
| `ImagePullingTimeout` | integer | `600` | CRI 镜像拉取请求超时时间，单位为秒，取值范围为 `1-3600`。任务可通过 `ccon run --pull-timeout` 覆盖（`0` 表示使用此默认值） |

### DNS 配置

容器 DNS 用于向用户提供集群内容器的域名解析服务。鹤思会为每个容器生成独一的 hostname，需要容器 DNS 才能在其他容器中解析该 hostname。

| 字段 | 类型 | 默认值 | 说明 |
|:-----|:-----|:-------|:-----|
| `Dns.ClusterDomain` | string | `cluster.local` | 集群域名。会作为**首位**搜索域追加到 `searches` |
| `Dns.Servers` | string[] | `['127.0.0.1']` | DNS 服务器列表（仅支持 IPv4） |
| `Dns.Searches` | string[] | `[]` | 额外搜索域列表 |
| `Dns.Options` | string[] | `[]` | DNS 选项（如 `ndots:5`） |

### SubID 配置

SubID（从属用户/组 ID）配置用于容器用户命名空间的安全隔离。

!!! warning
    若启用 `Managed`，请确认 `UidMappings` 和 `GidMappings` 覆盖了所有可能使用用户命名空间的 UID/主 GID，且各映射内部与彼此之间都不会重叠。未被覆盖的用户会在容器启动时直接失败。同时，映射范围必须小于 32 位 uint 整数限制，否则将导致未定义行为。

| 字段 | 类型 | 默认值 | 说明 |
|:-----|:-----|:-------|:-----|
| `Managed` | bool | `false` | 是否由鹤思自动管理 SubID 范围。<br>- `true`：按 `UidMappings`/`GidMappings` 自动校验并补齐 `/etc/subuid`、`/etc/subgid`<br>- `false`：管理员自行配置，鹤思仅校验系统中已有的 SubID |
| `UidMappings` | object[] | `[]` | 仅在 `Managed=true` 时使用。定义宿主机 UID 到 SubUID 的显式映射表。必须是非空数组，且需要覆盖所有会使用用户命名空间的 UID |
| `GidMappings` | object[] | `[]` | 仅在 `Managed=true` 时使用。定义宿主机主 GID 到 SubGID 的显式映射表。必须是非空数组，且需要覆盖所有会使用用户命名空间的主 GID |

映射项字段说明：

| 字段 | 类型 | 默认值 | 说明 |
|:-----|:-----|:-------|:-----|
| `Id` | int | — | 宿主机 UID/GID 区间起点 |
| `IdCount` | int | — | 从 `Id` 开始覆盖的 UID/GID 数量，必须大于 0 |
| `SubIdStart` | int | — | 该映射块中第一个账号对应的 SubID 起点 |
| `SubIdSize` | int | — | 每个账号分配的连续 SubID 数量，必须大于 0 |

对于命中的某条映射，鹤思会为 UID/GID 为 `target_id` 的账号分配区间：

`[SubIdStart + (target_id - Id) × SubIdSize, SubIdStart + (target_id - Id + 1) × SubIdSize)`

### BindFs 配置

BindFs 用于实现宿主机目录到容器内的用户 ID 映射挂载，解决用户命名空间下的权限问题。

| 字段 | 类型 | 默认值 | 说明 |
|:-----|:-----|:-------|:-----|
| `Enabled` | bool | `false` | 是否启用 BindFs 功能 |
| `BindfsBinary` | string | `bindfs` | bindfs 可执行文件路径 |
| `FusermountBinary` | string | `fusermount3` | fusermount 可执行文件路径（用于卸载 FUSE 文件系统） |
| `MountBaseDir` | string | `/mnt/crane` | BindFs 挂载点的基础目录。可以是绝对路径，或相对于 `CraneBaseDir` 的相对路径 |

!!! note "BindFs UID/GID 映射范围限制"
    `bindfs` 要求提交用户的底层创建属主 UID/GID 以及经偏移转换后的 inode UID/GID（`id + offset`）均位于 `[0, 2147483647]`（`INT32_MAX`）范围内。鹤思会在挂载前校验提交用户的 UID/有效 GID、映射后的容器 ID 以及挂载源目录自身经偏移后的 UID/GID；但对于混合属主卷内部的个别文件或子目录，若其偏移后的 UID/GID 超出 `[0, 2147483647]`（例如负偏移挂载下的 `root` 属主子条目），访问该条目时 `bindfs` 仍会返回 `EIO`。

### Pod 状态目录与升级说明

- **节点本地私有状态目录**：Pod 内部状态文件（`pod.bin` 与 `pod.lock`）按作业保存在 `<CraneBaseDir>/craned/pod/<job_id>/`（父目录与作业子目录权限均为 `0700`、文件权限 `0600`，归 `craned` 服务账号所有）。`craned` 仅在启动时预创建并加固 `<CraneBaseDir>/craned/pod/` 父目录，各作业 `<job_id>/` 目录的创建、写入与清理均由该作业的 `DAEMON` `csupervisor` 独占管理。`<CraneBaseDir>`（至少 `<CraneBaseDir>/craned/pod`）必须位于各计算节点的**本地可信文件系统**，切勿放在跨节点共享文件系统上——路径仅包含 `job_id`，共享目录会导致多节点容器作业在不同节点间互相冲突。同时须确保其上级路径仅允许服务账号或系统管理员修改。
- **崩溃残留与 `JobId` 复用边界**：正常 `DAEMON` Pod 退出会删除 `<CraneBaseDir>/craned/pod/<job_id>/` 及其中 `pod.{bin,lock}` 文件（若本地目录删除失败，例如磁盘只读，会记录告警并可能留下文件，但不会改写已完成作业的既有结果）。若 `csupervisor` 异常崩溃或被强杀，`<CraneBaseDir>/craned/pod/<job_id>/` 中可能残留状态文件，且若崩溃发生在 `RunPodSandbox` 成功之后，容器运行时中也可能遗留同名 Pod sandbox；节点会继续正常运行并按既有异常退出流程上报，且 `craned` 不执行启动期全目录清扫或孤儿 sandbox 回收。同节点存在活跃或正在清理的同 `JobId` 分配时，节点准入会直接拒绝重复分配；若运行时中仍存在前次遗留的同名 sandbox，同 `JobId` 在该节点再次执行时 `RunPodSandbox` 可能因名称占用而失败（如 `failed to reserve sandbox name`），需由管理员先移除残留 sandbox（例如使用 `crictl rmp`）。在运行时中不存在冲突 sandbox 且新执行通过节点准入后，新 `DAEMON` `csupervisor` 会核验目录权限并原子替换前次遗留的 `pod.{bin,lock}`（已运行的容器不依赖这两个文件）。
- **用户日志保持不变**：用户可见的容器日志仍位于 `<job.cwd>/<job_id>.out/<step_id>.<node>.log`（归作业用户所有，即使 `COMMON` 步骤在其他目录提交也归入 Pod 作业工作目录），可继续通过 `ccon logs` 查看。
- **升级要求**：遵循[集群配置](./configuration/config.md#killwait)中的通用升级约定（升级前应等待已有作业结束，包括排空所有运行中的容器作业），并保持 `craned` 与 `csupervisor` 使用同一版本部署（不支持新旧版本混用）。新版本不再回退读取早期开发版本遗留在用户工作目录 `<job.cwd>/<job_id>.out/` 中的旧 `.<node>.bin` / `.<node>.lock` 文件，残留点文件会被忽略。

## 镜像管理

鹤思系统并不直接管理镜像存储，容器运行时负责镜像的拉取与存储。

容器镜像可从以下位置获取：

- **公共仓库**：Docker Hub、GHCR、Quay.io 等
- **私有仓库**：企业内部 Registry
- **本地镜像**：通过 `ctr` 或 `crictl` 预先导入

建议您在集群中部署恰当的镜像加速器或私有 Registry 以提升拉取速度。

## 故障排除

请参阅[容器故障排除指南](../reference/container/troubleshooting.md)获取常见问题的解决方案。

## 相关文档

- [容器功能概览](../reference/container/index.md)：了解容器功能的整体定位与优势
- [核心概念](../reference/container/concepts.md)：理解容器作业、Pod、资源模型等概念
- [快速上手](../reference/container/quickstart.md)：快速体验容器作业提交
- [集群配置](./configuration/config.md)：完整的配置文件说明
