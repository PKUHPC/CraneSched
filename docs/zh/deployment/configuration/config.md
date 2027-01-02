# 集群配置

本指南说明如何通过 `/etc/crane/config.yaml` 文件配置鹤思，以设置集群拓扑、分区和调度策略。

!!! info
    配置文件在所有节点（控制节点和计算节点）上必须**完全相同**。任何更改都需要重启受影响的服务。

## 快速开始示例

一个 4 节点集群的最小配置：

```yaml
# 集群标识
ControlMachine: crane01
ControlMachineAddr: 10.0.0.1
ClusterName: my_cluster

# 数据库配置
DbConfigPath: /etc/crane/database.yaml

# 节点定义
Nodes:
  - name: "crane[01-04]"
    cpu: 4
    memory: 8G

# 分区定义
Partitions:
  - name: compute
    nodes: "crane[01-04]"
    priority: 5

DefaultPartition: compute
```

## 前置条件：Crane 系统用户

**仅控制节点**使用 systemd 启动时需要 `crane` 用户（软件包安装时自动创建）：

```bash
sudo groupadd --system crane 2>/dev/null || true
sudo useradd --system --gid crane --shell /usr/sbin/nologin --create-home crane 2>/dev/null || true
```

!!! note
    - 计算节点的 craned 服务以 root 运行，无需 crane 用户
    - 直接运行二进制文件时以当前用户身份运行，无需 crane 用户
    - 如果使用统一账号系统管理，需确保 `crane` 用户对 `CraneBaseDir` 目录有写权限

## 基本配置

### 集群设置

定义基本集群信息：

```yaml
# 运行 cranectld 的节点的主机名（控制节点）
ControlMachine: crane01

# 用于连接 cranectld 的可选地址。默认使用 ControlMachine。
ControlMachineAddr: 10.0.0.1

# 此集群的名称
ClusterName: my_cluster

# 数据库配置文件路径
DbConfigPath: /etc/crane/database.yaml

# 鹤思数据和日志的基础目录
CraneBaseDir: /var/crane/
```

- **ControlMachine**：控制节点主机名，用作控制节点身份和 TLS 目标名
- **ControlMachineAddr**：用于连接控制节点的可选地址。默认使用 `ControlMachine`
- **ClusterName**：在多集群环境中用于标识
- **CraneBaseDir**：所有相对路径基于此目录

### Slurm 兼容环境

```yaml
# 默认启用。要关闭兼容环境变量，请显式设置为 false。
EnableSlurmCompatibleEnv: true
```

启用后，作业和作业步在 `CRANE_*` 变量之外还会生成 `SLURM_*` 兼容变量，供现有脚本和 MPI 启动器使用。更改后重启相关服务以载入配置。作业与作业步的变量作用域、节点列表格式和任务编号见[作业环境变量](../../reference/job_env_vars.md)。此开关不会安装 `srun` 等命令入口，也不会自动启用全部 Slurm 命令选项。

### 节点定义

指定计算节点资源：

```yaml
Nodes:
  # 节点范围表示法
  - name: "crane[01-04]"
    NodeHostname: "crane[01-04].example.com"
    NodeAddr: "10.0.0.[1-4]"
    cpu: 4
    memory: 8G

  # 单个节点
  - name: "crane05"
    cpu: 8
    memory: 16G

  # 带有 GPU 的节点
  - name: "crane[06-07]"
    cpu: 8
    memory: 32G
    gres:
      - name: gpu
        type: a100
        DeviceFileRegex: /dev/nvidia[0-3]

  # FUTURE 占位节点（动态节点）
  - name: "future[01-02]"
    cpu: 8
    memory: 32G
    state: FUTURE
    features: [gpu, highmem]
```

**节点参数：**

- **name**：CraneSched 节点名或范围（例如，`node[01-10]`），也是用户看到和分区中使用的节点标识
- **NodeHostname**：可选，节点操作系统 hostname 或范围，用于本机 `craned` 匹配身份；默认等于 `name`
- **NodeAddr**：可选，`cranectld` 连接 `craned` 时使用的地址或范围；默认等于 `NodeHostname`
- **cpu**：CPU 核心数，必须大于 0，不超过 65536
- **memory**：总内存，必须大于 0 且不超过 10T（支持 K、M、G、T 后缀）
- **sockets**：CPU 插槽数，默认为 `1`，必须大于 0 且能整除 `cpu`。静态节点和 FUTURE 节点配置了非法 CPU、内存或插槽数时均会启动失败。
- **gres**：通用资源，如 GPU（可选）
- **state**：可选，目前仅支持 `FUTURE`，表示占位节点：启动时没有绑定实机，`craned -F [feature]` 启动的机器会被映射到一个硬件规格满足要求（实测 CPU 数、内存不低于配置值，且携带指定 feature）的空闲 FUTURE 节点上。FUTURE 节点必须归属某个分区，且不应配置 `NodeHostname`/`NodeAddr`（映射时以实机地址覆盖）。未映射的 FUTURE 节点不参与调度，也不计入分区资源总量；但其定义的资源计入作业提交时的容量上限校验，依赖这部分资源的作业会排队等待节点映射。
- **features**：可选，字符串列表形式的节点标签，目前用于 `craned -F <feature>` 的映射过滤

FUTURE 映射同时支持 `TLS.Enabled=true` 和 `TLS.Enabled=false`，控制器和计算节点须使用相同设置。首次反向连接请求中，`cranectld` 获取机器上报的 `gethostname()` 和连接来源地址。两种模式下，注册、心跳和状态更新均校验映射地址及当前会话。无需维护机器 hostname 白名单或重启控制器。`TLS.AllowedNodes` 用于前端证书签发，与 FUTURE 映射相互独立。

启用 TLS 时，`cranectld` 还会校验已认证的客户端证书。短 hostname 在证书校验和反向 TLS 连接时自动追加 `TLS.DomainSuffix`，例如 `worker01` 配合后缀 `crane.local` 使用 `worker01.crane.local`；完整 hostname 按上报值使用。FUTURE 节点沿用共享内部证书方案：控制器和计算节点部署同一份 `TLS.InternalCertFilePath` 证书与 `TLS.InternalKeyFilePath` 私钥。证书的 DNS SAN（缺省时使用 CN）须覆盖机器的 TLS 主机名；`*.crane.local` 这样的共享通配证书可供多台机器使用。普通用户证书不能用于节点映射。

节点的调度资源以 FUTURE 定义为准，宿主机探测值仅用于确认资源足够。`config.yaml` 中的定义在 ctld 启动时加载；运行时新增节点通过 `ccontrol create node` 指定资源，定义、FUTURE 映射以及节点运行时状态（drain 状态、原因、失联记录、电源状态与注册状态）持久化到 `.nodes` 状态文件，无需修改配置或重启 ctld。没有任何记录时该文件不存在；文件存在但为空会被视为损坏，控制器拒绝启动。如需回退到不支持仅含 `runtime_states` 的 `.nodes` 文件的旧版 `cranectld`，需先恢复升级前备份（若集群不存在动态节点与已映射 FUTURE 节点，也可删除 `.nodes` 文件后启动）。运行时创建的节点可以用相同的定义写入 `config.yaml`，重启后按配置文件节点管理并保留绑定。

FUTURE 定义必须省略 `gres` 或使用空列表；当前不支持动态设备初始化，非空 GRES 会导致配置校验失败。`craned -F` 的本地配置可以省略 `Nodes` 和 `Partitions`，`CranedForeground`、`Container` 等独立选项仍正常生效。

已绑定的 YAML FUTURE 节点在控制器重启时，名称、FUTURE 状态、CPU、内存、sockets、features 和所属分区必须与持久化定义一致；features 顺序和大小写、分区顺序的等价调整允许保留。分区策略（如 ACL、默认内存）可独立修改，`NodeHostname`/`NodeAddr` 不会覆盖已持久化绑定。修改受保护字段前，先 drain 节点，等待全部分配（包括 completing 作业）释放，移除关联 reservation，停止旧 Craned，再在旧 YAML 仍生效时执行 `ccontrol update NodeName=<name> State=FUTURE`。随后修改 YAML、重启 Ctld 并重新接入 Craned；接入时会重新校验 CPU、内存和请求的 feature。如已因冲突无法启动，先恢复旧 YAML，再按上述流程操作；不要删除用于恢复的 `.nodes` 文件。

Hostname 规则：

- `craned` 会用本机 short hostname 和完整 hostname 匹配 `name` 与 `NodeHostname`。
- 启用 TLS 时，`ControlMachine` 和 `NodeHostname` 需要配置为以 `TLS.DomainSuffix` 结尾的 FQDN。

**节点范围表示法：**

- `crane[01-04]` 展开为：crane01、crane02、crane03、crane04
- `cn[1-3,5]` 展开为：cn1、cn2、cn3、cn5
- `crane[01-04].example.com` 展开为：crane01.example.com、crane02.example.com、crane03.example.com、crane04.example.com

### 分区配置

将节点组织到分区中：

```yaml
Partitions:
  # CPU 分区
  - name: CPU
    nodes: "crane[01-04]"
    priority: 5

  # GPU 分区  
  - name: GPU
    nodes: "crane[05-08]"
    priority: 3
    DefaultMemPerCpu: 4096  # 每个 CPU 4GB（以 MB 为单位）
    MaxMemPerCpu: 8192      # 每个 CPU 最大 8GB

# 作业提交的默认分区
DefaultPartition: CPU
```

**分区参数：**

- **name**：分区标识符
- **nodes**：属于此分区的节点范围
- **priority**：值越高优先级越高（影响调度）
- **DefaultMemPerCpu**：每 CPU 默认内存（MB）。两个默认内存值均为零或省略时，在启动时按 YAML 分区中的非 FUTURE 节点计算一次。没有非 FUTURE 节点的分区必须显式配置正数 `DefaultMemPerCpu` 或 `DefaultMemPerNode`。后续增删节点不改变默认值，作业、步骤和分区查询使用同一个值。
- **MaxMemPerCpu**：每个 CPU 的最大内存（MB）（0 = 无限制）
- **MaxMemPerNode**：每个节点的最大内存（MB）（0 = 无限制）

这两项上限在分配作业时生效。继承内存和显式请求内存的步骤均受父作业已分配的资源约束。

### 调度策略

配置作业调度行为：

```yaml
# 调度算法
# 选项：priority/basic, priority/multifactor
PriorityType: priority/multifactor

# 在调度中优先考虑较小的作业
PriorityFavorSmall: true

# 优先级计算的最大时限（天-小时格式）
PriorityMaxAge: 14-0

# 优先级因子权重
PriorityWeightAge: 500           # 作业等待时间权重
PriorityWeightFairShare: 10000   # 公平份额权重
PriorityWeightJobSize: 0         # 作业大小权重（0=禁用）
PriorityWeightPartition: 1000    # 分区优先级权重
PriorityWeightQoS: 1000000       # QoS 优先级权重

CraneCtld:
  JobRequeue: true               # 是否默认允许批处理作业被重排
  MaxRequeueCount: 5             # 作业达到该重排次数后保持 Pending 并被 hold
```

## 网络设置

### 控制节点（cranectld）

```yaml
# cranectld 的监听地址和端口
CraneCtldListenAddr: 0.0.0.0
CraneCtldListenPort: 10011
CraneCtldForInternalListenPort: 10013
```

### 计算节点（craned）

```yaml
# craned 的监听地址和端口
CranedListenAddr: 0.0.0.0
CranedListenPort: 10010

# 健康检查设置
Craned:
  PingInterval: 15        # 每 15 秒 ping cranectld
  CraneCtldTimeout: 5     # cranectld 连接超时时间
  KillWait: 30
  SupervisorCompletionTimeout: 30
  ConstrainDeviceMemory: false
  ConstrainSwapSpace: true
  AllowedSwapSpace: 0
```

<a id="killwait"></a>

`Craned.KillWait` 控制计算节点任务在用户取消、运行时限或 Deadline 到期时的终止宽限期。
默认 `30` 秒，接受 `0` 至 `65533` 的整数。与 Slurm 的作业/步骤终止路径一致，
**实际最少等待 5 秒**，配置为 `0` 也不表示立即强杀。
普通批处理和交互（`crun`）任务先收到 `SIGCONT`，再收到 `SIGTERM`；宽限期结束后，
仍存活的任务进程收到 `SIGKILL`。提前退出的任务不必等满宽限期。重复取消不重新计时，
也不覆盖已经开始处理的终止原因。即使信号处理函数成功退出，取消、超时和 Deadline
仍按原有终态规则记账。资源在进程退出及现有清理流程完成后释放。

容器任务把相同宽限期传给 CRI `StopContainer`，由运行时完成停止和强制终止。
`calloc` 在登录节点启动的 shell 保留现有本地取消行为；正常完成和前端断线处理不变。
所有计算节点应配置相同的值；重启 Craned 后对新启动的 Supervisor 生效，已有 Supervisor
继续使用启动时接收的值。步骤进入终止流程时，Supervisor 会先在本地解冻该步骤的用户负载
cgroup 再发送信号；终止失败会重试，不重新开始宽限期。

CraneCtld、Craned 和 csupervisor 必须使用同一版本部署，不支持新旧版本混用。升级前应等待已有作业结束，
再一并更新三者。

`Craned.SupervisorCompletionTimeout` 控制 Craned 等待 Supervisor 收尾退出的时间，单位为秒，
取正整数，默认 `30`。超时后 Craned 发送 `SIGKILL`，保留已收到的步骤终态，缺少终态时报告失败。
启用 `RunInJob` 时，为 Job Epilog 留足时间。修改后需重启 Craned。

`Craned.PidsMaxPerCpu` 用于配置计算节点作业 cgroup 的 `pids.max` 上限（非负整数，默认
`1024`）。计算节点底层需启用内核 cgroup `pids` 控制器（与 `cpu`、`memory`、`io`/`blkio`、
`cpuset` 同等作为标准控制器）。非零时，Craned 按节点上分配给作业的核数计算
`clamp(ceil(allocated_cpus * PidsMaxPerCpu), 512, 4194304)` 并写入作业 cgroup 的
`pids.max`（内部下限 `512` 用于为 `csupervisor` 与步骤进程保留基本余量；写入失败会阻断作业
cgroup 创建）。设为 `0` 表示不写入限额，保持 `max`。修改后需重启 Craned；对新创建的作业
生效，已有运行中作业保留创建时的 `pids.max`。

`Craned.ConstrainSwapSpace`（布尔值，默认 `true`）控制是否在 cgroup 中限制 swap 使用量（cgroup v2 写 `memory.swap.max`，cgroup v1 写 `memory.memsw.limit_in_bytes`）；设为 `false` 时不限制 swap。`Craned.AllowedSwapSpace`（`0`–`100` 的数值，默认 `0`）在开启 `ConstrainSwapSpace` 时设置允许使用的 swap 占已分配内存上限的百分比（默认 `0` 表示不允许额外使用 swap，使 cgroup v1 与 v2 行为一致）。修改后需重启 Craned；新策略仅对新创建的 cgroup 和新启动的 Supervisor 生效，已有运行中的作业会保持原有 swap 限制直至结束。

`Craned.ConstrainDeviceMemory`（布尔值，默认 `false`）控制显式 GPU shard 的设备内存强制。`false` 仅按库存执行调度共享和整卡/shard 互斥，不写入 `dmem.max`/`dmem.min` 配额；`true` 会在放行工作负载前同时实施设备 ACL 与精确的 `dmem.max`/`dmem.min` 字节限额，要求 cgroup v2、可用的 dmem 控制器和 eBPF 支持。缺少显式映射、dmem 能力、策略不匹配或清理不完整时按失败关闭处理，不发布可运行库存。修改后需重启 Craned；运行中分配的 dmem 限制只做只读核对，配置变化会使恢复失败并隔离节点。

## 高级选项

### TLS 加密

启用节点之间的加密通信：

```yaml
TLS:
  Enabled: true
  InternalCertFilePath: /etc/crane/tls/internal.pem
  InternalKeyFilePath: /etc/crane/tls/internal.key
  ExternalCertFilePath: /etc/crane/tls/external.pem
  ExternalKeyFilePath: /etc/crane/tls/external.key
  CaFilePath: /etc/crane/tls/ca.pem
  DomainSuffix: crane.local
  AllowedNodes: "crane[01-10]"
```

### Gres配置

> 设备资源相关配置

定义 GPU、NPU 和其他加速器等通用资源：

```yaml
Nodes:
  - name: "gpu[01-02]"
    cpu: 16
    memory: 64G
    gres:
      - name: gpu
        type: a100
        # 设备文件配置二选一：DeviceFileRegex 或 DeviceFileList
        # 1) DeviceFileRegex：每个展开项对应 1 个设备（适用于“一设备一文件”）
        DeviceFileRegex: /dev/nvidia[0-3]
        #
        # 2) DeviceFileList：YAML 序列；序列中每个元素对应 1 个设备，
        #    该元素可以展开为该设备的多个设备文件（适用于“一设备多文件”）。
        #    注意：系统会使用“展开后的第一个路径”作为该设备的 slot id。
        # DeviceFileList:
        #   - /dev/accel0,/dev/accel0_ctl
        #   - /dev/accel1,/dev/accel1_ctl
        #   - /dev/accel2,/dev/accel2_ctl
        #   - /dev/accel3,/dev/accel3_ctl
        #
        # CDI 设备名称配置（可选，用于容器场景的设备注入）二选一：
        # 1) DeviceCDIRegex：CDI 完全限定名称，使用 hostlist 语法展开。
        # DeviceCDIRegex: nvidia.com/gpu=GPU[0-3]
        #
        # 2) DeviceCDIList：显式列出 CDI 完全限定名称，每个设备一项。
        # DeviceCDIList:
        #   - nvidia.com/gpu=GPU0
        #   - nvidia.com/gpu=GPU1
        #   - nvidia.com/gpu=GPU2
        #   - nvidia.com/gpu=GPU3
        #
        # 运行时的环境注入器
        EnvInjector: nvidia
```

**Gres 参数：**

- **name**：一般是资源类型如：`GPU`，`NPU`等
- **type**：一般是资源型号如：`A100`，`3090`等
- **DeviceFileRegex**: 资源对应的 /dev 目录下的设备文件，适用于一个物理设备对应一个设备文件的资源，**每个文件对应系统内的一个 Gres 资源**，支持 Regex 格式。常见设备对应设备文件。如 Nvidia、AMD、海光 DCU、昇腾等。
- **DeviceFileList**：适用于**一个物理设备对应多个 /dev 目录下设备文件的 Gres 资源**。
  - 类型：必须为 YAML 序列（list）。
  - 语义：序列中每个元素对应系统内的一个 Gres 设备；该元素可以展开为该设备的多个设备文件路径。
  - 注意：系统使用“展开后的第一个路径”作为该设备的 slot id，建议把主设备节点（如 `/dev/nvidiaX`）放在最前面。

DeviceFileRegex 与 DeviceFileList 二选一；以上设备文件必须存在，**否则 Craned 启动时将报错退出**。

- **DeviceCDIRegex**：用于容器场景的 [CDI（Container Device Interface）](https://github.com/cncf-tags/container-device-interface) 设备注入。通过 hostlist 语法批量展开 CDI 完全限定名称（Fully Qualified Device Name），格式为 `vendor/class=device`，如 `nvidia.com/gpu=GPU[0-3]`。展开后的数量**必须**与 DeviceFileRegex / DeviceFileList 展开的设备数量相同。
- **DeviceCDIList**：显式列出每个设备对应的 CDI 完全限定名称，每个列表项对应一个设备。

DeviceCDIRegex 与 DeviceCDIList 二选一，且同 name:type 下的**所有设备必须全部配置 CDI 或全部不配**，不允许部分配置，否则 Craned 启动时将报错退出。CDI 名称数量必须与设备文件数量一一对应。

!!! note "CDI 配置何时需要"
    CDI 配置仅在使用容器功能（`ccon`）运行作业且需要在容器内访问设备时需要。非容器作业（`cbatch`、`crun`）不需要 CDI 配置，它们直接通过 cgroup 访问设备文件。如果集群不使用容器功能，或设备厂商已通过运行时 Hook（如 NVIDIA Container Toolkit）注入设备，也无需配置 CDI。

- **EnvInjector**: 设备需要注入的环境变量

  -  可选值：对应环境变量
  - `nvidia`：`CUDA_VISIABLE_DEVICES`
  - `hip`：`HIP_VISIABLE_DEVICES`
  - `ascend`：`ASCEND_RT_VISIBLE_DEVICES`

- 常见厂商设备文件路径及相关配置

| 厂商        | 设备文件路径            | EnvInjector |
| :---------- | :---------------------- | :---------- |
| Nvidia      | /dev/nvidia0 ...        | nvidia      |
| AMD/海光DCU | /dev/dri/renderD128... | hip         |
| 昇腾        | /dev/davinci0 ...       | ascend      |
| 天数智芯    | /dev/iluvatar0 ...      | nvidia      |

#### 显式 GPU shard 共享

NVIDIA 节点可把一份显式配置的物理 GPU 划分为固定数量的 shard。节点配置必须同时给出 `gpu` 与 `shard` 条目，且只支持一个 `shard` 映射、单个设备文件绑定：

```yaml
Nodes:
  - name: "gpu01"
    cpu: 16
    memory: 64G
    gres:
      - name: gpu
        type: a100
        DeviceFileList:
          - /dev/nvidia3
        EnvInjector: nvidia
        # 必须显式指定内核 dmem.capacity 中的 region；off 表示禁用共享
        DmemRegion: gpu/0000:03:00/vidmem
      - name: shard
        type: a100
        DeviceFileList:
          - /dev/nvidia3
        # 物理 GPU 的总 shard 数，必须为正整数
        Count: 16
```

- 启用 `shard` 时，节点上的每个 `gpu` 条目都必须设置非空的 `DmemRegion` 或 `off`。`DmemRegion` 必须与内核 `dmem.capacity` 中的 region 一致；不会自动探测 PCI 地址或 region。`off` 会把该 GPU 排除出共享调度。
- `shard` 的 `type` 必须与对应物理 GPU 的 `type` 一致；`Count` 是物理 GPU 可切分的总数，必须是正整数。每个 shard 的字节配额为 `floor(capacity_bytes / Count) * allocated_shards`。
- 共享分配与整卡 GPU 分配互斥：只要该 GPU 仍有 shard 被占用，整卡请求就不会被调度；分配整卡后也不会再分配该 GPU 的 shard。释放会幂等恢复库存。
- 作业可用 `--gres=shard:a100:4`（或 `--gres=shard:4`）请求 shard，必须是单节点；`shard` 请求不支持数组作业、reservation 或共享容器步骤，多节点请求和单个 `shard` 映射绑定多个 GPU 文件会被拒绝。普通 GPU 节点不配置 `shard` 时无需设置 `DmemRegion`，原有整卡行为不变。
- 启用 `EnableSlurmCompatibleEnv` 时，共享分配还会生成 `SLURM_SHARDS_ON_NODE` 和 `SLURM_SHARD_MEM_PER_GPU`（每项为 `PCI=<MiB>M`，逗号分隔，例如 `0000:03:00.0=1024M`）；无论开关是否启用，都会清除继承的同名旧变量。详见[作业环境变量](../../reference/job_env_vars.md)。
- 启用 `ConstrainDeviceMemory` 时，Craned 在启动工作负载前写入并回读 `dmem.max`/`dmem.min`；Supervisor 启动前重新校验 cgroup 策略、分配快照和配额，恢复只读校验且不回写运行中配额。若 cgroup ACL、dmem 写入/回读、快照或清理失败，Craned 会阻止新的共享或整卡 GPU 工作负载启动，在可写时创建 `CraneBaseDir/shard-launch-blocked`（内容为原因），并在注册/心跳时请求节点 drain、重试失败的 drain 请求。  即使本地标记无法写入，控制器侧保存的 drain 原因仍会在重启后维持隔离。处理时先 drain 节点、等待相关分配清理或结束，清除节点 drain，在标记仍存在时先停止 Craned 再删除标记，然后重新启动 Craned。不要在运行中手动删除 `CraneBaseDir/shared-cgroup-snapshots` 下的快照。

### 队列限制

控制作业队列大小和调度行为：

```yaml
# 队列中的最大挂起作业数（最大值：900000）
PendingQueueMaxSize: 900000

# 每个周期调度的作业数（最大值：200000）
ScheduledBatchSize: 100000

# 当队列已满时拒绝作业
RejectJobsBeyondCapacity: false
```

### 分区访问控制

按账户限制分区访问：

```yaml
Partitions:
  - name: restricted
    nodes: "special[01-04]"
    priority: 10
    # 只有这些账户可以使用此分区
    AllowedAccounts: project1,project2
    
  - name: public
    nodes: "compute[01-20]"
    priority: 5
    # 除这些账户外所有账户都可以使用此分区
    DeniedAccounts: banned_account
```

!!! warning
    `AllowedAccounts` 和 `DeniedAccounts` 互斥。如果设置了 `AllowedAccounts`，则忽略 `DeniedAccounts`。

### 日志和调试

配置日志级别和位置：

```yaml
# 日志级别：trace、debug、info、warn、error
CraneCtldDebugLevel: info
CranedDebugLevel: info

# 日志文件路径（相对于 CraneBaseDir）
CraneCtldLogFile: cranectld/cranectld.log
CranedLogFile: craned/craned.log

# 在前台运行（对调试有用）
CraneCtldForeground: false
CranedForeground: false

CraneCtld:
  # cranectld的单个日志文件大小限制
  MaxLogFileSize: 50M
  # cranectld保留的日志文件最大数量
  MaxLogFileNum: 3  

Craned:
  # craned的单个日志文件大小限制
  MaxLogFileSize: 50M
  # craned保留的日志文件最大数量
  MaxLogFileNum: 3

Supervisor:
  # supervisor的单个日志文件大小限制
  MaxLogFileSize: 50M
  # supervisor保留的日志文件最大数量
  MaxLogFileNum: 3
            
```


### Supervisor 配置

Supervisor 是鹤思的作业执行管理组件,负责在计算节点上监控和控制作业步骤（step）。

```yaml
Supervisor:
  # Supervisor 可执行文件路径
  Path: /usr/libexec/csupervisor
  
  # Supervisor 日志级别: trace, debug, info, warn, error
  DebugLevel: trace
  
  # 日志目录(相对于 CraneBaseDir)
  LogDir: supervisor

  # 每个 Supervisor 进程创建的工作线程数
  ThreadPoolSize: 4
```

**Supervisor 参数:**

- **Path**: Supervisor 可执行文件的完整路径。默认路径为 `/usr/libexec/csupervisor`,通常在安装时已正确设置。
- **DebugLevel**: 控制 Supervisor 日志的详细程度。可选值包括 `trace`(最详细)、`debug`、`info`、`warn`、`error`(最简略)。生产环境建议使用 `info` 或 `warn`。
- **LogDir**: Supervisor 日志文件的专用目录，相对于 `CraneBaseDir` 配置项。目录归 Craned 的运行用户和组所有，权限为 `0700`；日志文件权限为 `0600`，轮转时保持相同权限。普通作业用户不能读取这些内部诊断日志。该路径的所有祖先目录都必须可信且不能被不受信任的用户写入。不要与作业脚本或输出目录共用，也不要将该目录设为符号链接。
- **ThreadPoolSize**: 每个 Supervisor 进程创建的工作线程数。默认值为 `4`；配置为 `0` 时使用宿主机硬件并发数。

!!! tip
    在排查作业执行问题时,可以临时将 `DebugLevel` 设置为 `debug` 或 `trace` 以获取更详细的日志信息。

## 容器支持

鹤思支持通过 CRI（容器运行时接口）在容器中运行作业：

```yaml
Container:
  # 启用容器支持（实验性）
  Enabled: false

  # 容器运行时套接字路径
  RuntimeEndpoint: /run/containerd/containerd.sock

  # 镜像服务套接字路径（通常与 RuntimeEndpoint 相同）
  ImageEndpoint: /run/containerd/containerd.sock

  # 普通 CRI 请求超时时间，单位：秒
  CriRequestTimeout: 120

  # 镜像拉取超时时间，单位：秒，取值范围：1-3600
  ImagePullingTimeout: 600

  # DNS 配置
  Dns:
    ClusterDomain: "cluster.local"
    Servers:
      - "127.0.0.1"
    Searches: []
    Options: []
```

更多容器相关配置请参见[容器运行时配置指南](../container.md)。

## Craned健康检查配置
```yaml
HealthCheck:
  # 将要执行的健康检查脚本的绝对路径
  Program: /path/to/your/script
  # 指定了两次周期性健康检查之间的时间间隔，单位为秒
  Interval: 60
  # 精确控制 HealthCheckProgram 在何种节点状态下被触发。
  NodeState: ANY
  # 指示在 HealthCheckInterval 定义的时间周期内，随机地错开检查的启动时间，而不是在每个周期的开始时刻同时启动
  Cycle: false
```

`NodeState`有以下选项：

- **IDLE**：仅当节点上没有任何作业分配时执行检查。这是最安全、最保守的选项，因为它完全避免了对正在运行的应用程序产生任何性能影响。

- **ALLOC**：仅当节点处于完全分配（ALLOCATED）状态时执行检查。这种方式覆盖更全面，但存在干扰作业性能的风险。

- **MIXED**：当节点处于部分分配状态时执行检查。

- **ANY**：无论节点处于何种分配状态，都执行检查。这提供了最广泛的监控覆盖，但同时也带来了最高的作业干扰风险。

- **NONDRAINED_IDLE**：当节点上没有任何作业分配且节点状态不为DRAIN时执行检测。

- **START_ONLY**：只有Craned启动时执行一次。

## 应用更改

修改配置后：

1. **分发到所有节点**：
   ```bash
   # 使用 pdsh
   pdcp -w crane[01-04] /etc/crane/config.yaml /etc/crane/
   ```

2. **重启服务**：
   ```bash
   # 控制节点
   systemctl restart cranectld
   
   # 计算节点
   pdsh -w crane[01-04] systemctl restart craned
   ```

3. **验证更改**：
   ```bash
   cinfo  # 检查节点和分区状态
   ```

## 故障排除

**节点未显示**：检查 `ControlMachine` 是否标识控制节点，并确认 `ControlMachineAddr` 指向可访问的控制节点地址。

**配置不匹配警告**：确保所有节点上的 `/etc/crane/config.yaml` 完全相同。

**作业未调度**：验证分区配置和节点成员关系。

**资源限制**：检查请求的资源是否超出节点定义。
