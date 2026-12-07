# ccontrol 控制集群资源

**ccontrol是用于管理和控制鹤思集群资源的命令行工具。**

ccontrol提供SQL风格的语法来管理鹤思集群中的节点、分区、作业和预留资源。该工具支持查看状态、更新配置、暂挂/释放作业以及创建/删除预留资源等操作。

## 作业查询可见性

作业和作业步的状态、资源、时间及节点摘要仍可公开查询。命令行、环境变量、工作目录、
附加属性及容器元数据仅向已认证的作业属主或全局 `Operator/Admin/Root` 角色返回；
同账户成员或 coordinator 不因此获得他人的私有详情。作业步详情还要求父作业与该步均获授权。
容器镜像密码对所有查询者均不回显，执行和持久化所用的原值不变。

文本中的受限字段显示 `<restricted>` 或省略；JSON 保持字段类型，以空值或省略消息块表示，
并通过 `query_visibility` 区分 `QUERY_VISIBILITY_PUBLIC` 与 `QUERY_VISIBILITY_DETAILS`。筛选用户、Job ID 或切换输出格式不会提升权限。
这些规则同样适用于 `cacct`、`cqueue`、`ccon`、`ceff`、监控插件的作业查询及对应的 Slurm wrapper。

非 TLS 连接不能证明调用者 UID，因此只返回公开摘要，即使调用者是作业属主或 root。
`ccon logs/inspect/inspectp` 和需要读取原始附加属性的更新操作在详情不可见时明确失败。
前后端必须使用配套版本；升级此功能不需要数据库迁移。

`show config` 仍直接展示本地公开配置，不增加管理员限制；配置文件权限和 TLS 文件路径展示不变。

## 命令结构

```
ccontrol <操作> <实体> [选项]
```

### 操作类型

- **show** - 显示实体信息
- **update** - 修改实体属性
- **hold** - 暂挂实体（阻止作业启动）
- **release** - 释放先前暂挂的实体
- **create** - 创建新实体
- **delete** - 删除现有实体
- **reset** - 重置内部计数器或状态（高级运维命令，仅管理员）

### 实体类型

- **node** - 计算节点
- **partition** - 节点分区
- **job** - 作业/任务
- **step** - 作业步骤（作业内的子执行单元）
- **reservation** - 资源预留
- **lic** - 许可证
- **hostnames** - 将节点列表表达式展开为主机名

## 全局选项

- **-h/--help**: 显示帮助信息
- **-v/--version**: 显示版本信息
- **-J/--json**: 以JSON格式输出结果
- **-C/--config**: 指定配置文件路径（默认："/etc/crane/config.yaml"）

## 命令手册

### Show 命令

#### 显示节点

显示计算节点的信息。

```bash
# 显示所有节点
ccontrol show node

# 显示特定节点
ccontrol show node <节点名>
```

**示例：**
```bash
ccontrol show node
ccontrol show node crane01
```
```text
[root@CraneProject CraneSched]# ccontrol show node
NodeName=CraneProject State=idle[power_idle] CPU=2.00 AllocCPU=0.00 FreeCPU=2.00
    RealMemory=2048M AllocMem=0 FreeMem=2048M
    Gres=None AllocGres=None FreeGres=None
    Partition=CPU RunningJob=0 Version=unknown
    Os=Linux 5.14.0-570.23.1.el9_6.x86_64 #1 SMP PREEMPT_DYNAMIC Thu Jun 26 19:29:53 UTC 2025
    BootTime=2025-07-04 16:09:10 CranedStartTime=2025-07-04 16:57:15
    LastBusyTime=unknown
```

#### 显示分区

显示分区的信息。

`TotalCPU/TotalMem/TotalGres` 包含配置中的 DOWN 节点容量；`AvailCPU/AvailMem/AvailGres` 只累计在线节点的空闲资源。节点变为 DOWN 后，其空闲资源不再计入可用量；节点仍为 DOWN 时释放作业资源也不会增加可用量。`Alloc*` 仍可包含暂时离线节点上尚未释放的作业资源，因此不能假定 `Total = Avail + Alloc`。

```bash
# 显示所有分区
ccontrol show partition

# 显示特定分区
ccontrol show partition <分区名>
```

**示例：**
```bash
ccontrol show partition
ccontrol show partition CPU
```
```text
[root@CraneProject CraneSched]# ccontrol show partition
PartitionName=CPU State=UP
    AllowedAccounts=ALL DeniedAccounts=None
    TotalNodes=1 AliveNodes=1
    TotalCPU=2.00 AvailCPU=2.00 AllocCPU=0.00
    TotalMem=2048M AvailMem=2048M AllocMem=0
    TotalGres=None AvailGres=None AllocGres=None
    DefaultMemPerCPU=1024M MaxMemPerCPU=0
    HostList=CraneProject
```

#### 显示作业

显示作业的信息。

`Deadline` 显示作业的绝对截止时间（本地时区），未设置时显示 `unknown`；它不同于 `TimeLimit` 的运行时长限制。数组子任务继承父数组的截止时间。

历史记录中的 `CpusPerTask=Unknown` 或 `ReqRes` 的 `gres=Unknown` 表示旧记录缺少请求任务数或请求 GRES，不能解释为 0 或未请求资源。已知未请求 GRES 时显示 `None`。请求资源和实际分配资源分别展示，不能用后者反推缺失的请求；详见 [cacct](cacct.md)。

```bash
# 显示所有作业
ccontrol show job

# 显示特定作业
ccontrol show job <作业ID>
```

**示例：**
```bash
ccontrol show job
ccontrol show job 12345
```

```text
[root@CraneProject CraneSched]# ccontrol show job
JobId=12345 JobName=Test_Job
        User=root(0) GroupId=root(0) Account=ROOT
        JobState=Running RunTime=00:00:05 TimeLimit=00:03:01 SubmitTime=2026-03-18 20:16:12
        StartTime=2026-03-18 20:16:14 EndTime=2026-03-18 20:19:15 Deadline=unknown Partition=CPU NodeList=crane01 ExecutionHost=crane01
        CmdLine="cbatch cbatch_test.sh" Workdir=/root
        Priority=0 Qos=UNLIMITED CpusPerTask=1 MemPerNode=20M
        ReqRes:node=1 cpu=1.00 mem=20M gres=None
        AllocRes:node=1 cpu=1.00 mem=20M gres=None
        ReqNodeList=None ExcludeNodeList=None
        Exclusive=false Comment= Wckey=
        SubmitNode=crane01
```

#### 显示步骤

显示作业步骤的详细信息。

```bash
# 显示特定步骤
ccontrol show step <job_id>.<step_id>

# 显示所有步骤（需要--all标志）
ccontrol show step --all
```

**语法：**
- 步骤ID格式：`jobid.stepid`（例如：`123.1`、`456.2`）

**输出字段：**
- **StepId**：步骤标识符，格式为`jobid.stepid`
- **Name**：步骤名称
- **Partition**：分区名称（从父作业继承）
- **User**：用户名
- **Account**：账户名称（从父作业继承）
- **QoS**：服务质量（从父作业继承）
- **State**：当前步骤状态（PENDING、RUNNING、COMPLETED、FAILED、CANCELLED）
- **TimeLimit**：步骤的时间限制
- **ElapsedTime**：步骤开始以来的已用时间
- **NodeList**：分配给步骤的节点
- **CPUs**：分配给步骤的CPU数量
- **Memory**：分配给步骤的内存
- **GRES**：分配给步骤的通用资源（GPU等）
- **StartTime**：步骤开始时间

**示例：**

```bash
# 显示作业123的步骤1的详细信息
ccontrol show step 123.1

# 显示作业456的步骤2的详细信息
ccontrol show step 456.2
```

**示例输出：**
```
StepId=123.1 StepName=task1
Partition=compute Account=research_group QoS=normal
State=RUNNING TimeLimit=01:00:00 ElapsedTime=00:15:30
NodeList=node[01-02] CPUs=8 Memory=4096MB
GRES=gpu:2
StartTime=2025-01-15T10:30:00
```

**使用说明：**
- 步骤从父作业继承分区、账户和QoS
- 使用`cqueue --step`获取所有步骤的列表视图
- 使用`ccontrol show step`获取特定步骤的详细信息
- 步骤状态包括：PENDING、RUNNING、COMPLETED、FAILED、CANCELLED

#### 显示预留

显示预留资源的信息。
所有已注册的 Crane 用户均可查询预留，无需管理员权限，也无需具有该预留的使用权限。未注册为 Crane 用户的系统用户不能查询预留。

```bash
# 显示所有预留
ccontrol show reservation

# 显示特定预留
ccontrol show reservation <预留名称>
```

**示例：**
```bash
ccontrol show reservation
ccontrol show reservation my_reservation
```

```text
[root@CraneProject CraneSched]# ccontrol show reservation
No reservation is available.
```


#### 显示许可证

显示许可证的信息。

```bash
# 显示所有许可证
ccontrol show lic

# 显示特定许可证
ccontrol show lic <许可证名称>
```

**示例：**
```bash
ccontrol show lic
ccontrol show lic my_lic
```
```
LicenseName=ansys
        Total=100 Used=0  Free=100
LicenseName=fluent
        Total=30 Used=0  Free=30
```

#### 展开主机名

展开节点列表表达式，每行输出一个主机名。也可以使用单数形式 `hostname`
作为实体名称。展开操作在本地完成，不会查询控制器。

```bash
ccontrol show hostnames [<节点列表>]
```

**示例：**

```console
$ ccontrol show hostnames 'node[01-03]'
node01
node02
node03

$ ccontrol show hostname 'rack[0-1]_blade[01-02]'
rack0_blade01
rack0_blade02
rack1_blade01
rack1_blade02
```

省略 `<节点列表>` 时，`ccontrol` 按顺序使用第一个非空的环境变量：
`SLURM_JOB_NODELIST`、`SLURM_NODELIST`、`CRANE_JOB_NODELIST`、`CRANE_NODELIST`。因此可以在已分配
资源的作业中直接生成 hostfile：

```bash
ccontrol show hostnames > hostfile
```

也可以通过 `cwrapper` 使用兼容 Slurm 的写法：

```bash
scontrol show hostnames 'node[01-03]'
scontrol show hostnames > hostfile
```

未显式指定节点列表时，`scontrol` 依次检查 `SLURM_JOB_NODELIST`、
`SLURM_NODELIST`、`CRANE_JOB_NODELIST` 和 `CRANE_NODELIST`。

### Update 命令

#### 更新节点

修改节点属性，通常用于排空或恢复节点。

```bash
ccontrol update nodeName=<节点名> state=<状态> [reason=<原因>]
```

**参数：**

- **nodeName**（必需）：要更新的节点名称
- **state**（必需）：节点的新状态
  - `drain` - 阻止在该节点上调度新作业
  - `resume` - 使节点再次可用于调度
  - `future` - 解除 FUTURE 节点的实机绑定并保留定义；等待作业分配和资源预留
    结束后，停止该机器的 craned
- **reason**（排空时必需）：排空节点的原因

**示例：**
```bash
# 排空节点
ccontrol update nodename=crane01 state=drain reason="维护"

# 恢复节点
ccontrol update nodename=crane01 state=resume
```

```text
[root@CraneProject CraneSched]# ccontrol update nodename=test_node state=drain reason="test"
Failed to modify node: test_node. Reason: Invalid node name specified..
ERRO[0000] change node state failed:                     
ERRO[0000] command execution failed
```

#### 更新作业

修改作业属性，包括优先级、时间限制、备注和邮件设置。

```bash
ccontrol update jobid=<作业ID> [priority=<优先级>] [timelimit=<时间限制>] [comment=<备注>] [mailuser=<邮箱>] [mailtype=<类型>] [deadline=<截止时间>] [dependency=<依赖条件>]
```

**参数：**

- **jobid**（必需）：要更新的作业ID
- **priority**（可选）：新的优先级值（浮点数）
- **timelimit**（可选）：新的时间限制（格式：HH:MM:SS 或 D-HH:MM:SS）
- **comment**（可选）：作业的新备注字符串
- **mailuser**（可选）：接收通知的邮箱地址
- **mailtype**（可选）：邮件通知类型（NONE, BEGIN, END, FAIL, TIMELIMIT, ALL）
- **deadline**（可选）：截止时间(多种时间格式)
- **dependency**（可选）：新的作业依赖表达式（仅限排队中作业，整体替换；留空 `dependency=` 可清空依赖）
**示例：**
```bash
# 更新作业优先级
ccontrol update jobid=11 priority=100

# 更新时间限制
ccontrol update jobid=11 timelimit=01:00:00

# 更新多个属性
ccontrol update jobid=11 priority=1 timelimit=01:00:00 comment="高优先级作业"

# 更新邮件通知
ccontrol update jobid=11 mailuser=user@example.com mailtype=END

# 更新作业依赖或清空依赖
ccontrol update jobid=11 dependency=afterok:10
ccontrol update jobid=11 dependency=
```

```text
[root@CraneProject CraneSched]# ccontrol update jobid=11 priority=1 timelimit=01:00:00
Failed to modify job: 11. Reason: Task #11 was not found in pending queue..
ERRO[0000] change task priority failed:
Failed to modify job: 11. Reason: Task #11 was not found in running or pending queue..
ERRO[0000] change task time limit failed:
ERRO[0000] command execution failed
```

#### 更新分区

修改分区访问控制列表。

```bash
ccontrol update partitionName=<分区> [accounts=<账户列表>] [deniedaccounts=<账户列表>]
```

**参数：**

- **partitionName**（必需）：要更新的分区名称
- **accounts**（可选）：允许使用分区的账户列表（逗号分隔）
- **deniedaccounts**（可选）：禁止使用分区的账户列表（逗号分隔）

**注意：** 当设置了AllowedAccounts时，DeniedAccounts将不会生效。

**示例：**
```bash
# 允许特定账户
ccontrol update partition=GPU accounts=research,staff

# 禁止特定账户
ccontrol update partition=CPU deniedaccounts=guest
```

```text
[root@CraneProject CraneSched]# ccontrol update partitionName=test accounts=test_user
ERRO[0000] Modify partition test failed: The entered account does not exist.
ERRO[0000] command execution failed
```

### Hold 和 Release 命令

#### 暂挂作业

暂挂指定作业以阻止其启动。

普通用户暂挂的作业显示排队原因为 `JobHeldUser`，管理员暂挂的作业显示
`JobHeldAdmin`。通过 `cbatch --hold` 提交的作业显示 `JobHeldUser`。
系统自动暂挂及未记录操作者信息的旧版持久化作业显示 `JobHeldUser`。
暂挂来源会在控制器重启后保留。

管理员可以解除任何暂挂。作业所有者可以解除用户暂挂，但不能修改或解除
管理员暂挂。管理员暂挂会替换已有的用户暂挂及其定时器。

```bash
ccontrol hold <作业ID> [timelimit=<时长>]
```

**参数：**

- **作业ID**（必需）：要暂挂的作业ID
- **timelimit**（可选）：暂挂作业的时长（格式：HH:MM:SS）

**示例：**
```bash
# 无限期暂挂作业
ccontrol hold 1

# 暂挂作业1小时
ccontrol hold 1 timelimit=01:00:00
```
```text
[root@CraneProject CraneSched]# ccontrol hold 1 timelimit=01:00:00
Failed to modify job: 1. Reason: Task #1 was not found in pending queue..
ERRO[0000] hold jobs failed:
ERRO[0000] command execution failed
```

#### 释放作业

释放先前暂挂的作业。

```bash
ccontrol release <作业ID>
```

**示例：**
```bash
ccontrol release 1
```

```text
[root@CraneProject CraneSched]# ccontrol release 1
Failed to modify job: 1. Reason: Task #1 was not found in pending queue..
ERRO[0000] release jobs failed:
ERRO[0000] command execution failed
```

### Create 和 Delete 命令

#### 创建和删除动态节点

FUTURE 映射遵循 `TLS.Enabled`，同时支持加密与非加密连接，控制器和计算节点须使用相同设置。`cranectld` 从首次反向连接请求的候选信息中获取机器 hostname。启用 TLS 时，还会校验客户端证书，短 hostname 在证书校验和反向 TLS 连接时自动追加 `TLS.DomainSuffix`；此时请按[节点定义](../deployment/configuration/config.md#节点定义)的要求部署集群共享的内部证书与私钥，普通用户证书不能用于节点映射。两种模式下，注册、心跳和状态更新均校验映射地址及当前会话。机器接入无需维护 hostname 白名单、修改配置或重启控制器。

管理员可以在线创建 FUTURE 占位节点，无需修改配置文件或重启控制器：

```bash
ccontrol create node NodeName=future[01-02] State=FUTURE CPUs=8 RealMemory=32G Partition=CPU Features=compute
craned -F compute
ccontrol show node future01
```

`NodeName`、`State`、`CPUs`、`RealMemory` 和 `Partition` 必填。
`Partition` 支持逗号分隔的已有分区，`Features` 为可选标签列表；`Sockets` 默认为 1，必须整除 CPU 数。
`RealMemory` 无单位时按 MiB 解释，也支持 B、K、M、G、T。
单节点资源上限为 65536 核和 10T 内存，`ccontrol` 和 `cranectld` 使用同一组限制，YAML 节点配置同样受其约束。
映射要求 CPU 数、物理内存不低于配置值，feature 匹配不区分大小写。内存容差仅 0.01G，`RealMemory` 应按机器实测内存填写（标称 8G 的机器实测通常不足 8G）。
有多个空闲占位节点满足要求时：未指定 feature 的机器优先使用不带 feature 的节点；其次选择 CPU、内存最接近机器规格的节点；最后按节点名自然序（`n2` 先于 `n10`）选择。
本轮仅支持 FUTURE，以及 CPU、内存、socket 和 feature 定义；不支持 CLOUD、EXTERNAL、动态 GRES 或 `-Z` 自注册。
计算节点会从控制器取得映射节点的资源定义，调度容量以创建时指定的 CPU 和内存为准，宿主机探测值仅用于确认资源足够。本地配置仍需包含控制器连接及运行环境配置；运行时创建的定义会持久化，无需修改 `config.yaml` 或重启 ctld。

`craned -F` 通过现有配置和注册流程异步接入，收到节点定义后初始化资源并恢复作业。同一机器重连复用原绑定，hostname 变化时按来源地址识别；重连时更换 feature 仍沿用原绑定并记录告警。配置失败时保留绑定并通过该流程重试。未找到匹配的占位节点时，craned 每 2 秒重试一次。运行中的 craned 所映射的节点被重置或删除后，该 craned 重连时会被要求退出，需重启 `craned -F` 才能重新接入。每轮连接使用独立 session，节点删除或重新绑定后，旧 session 的注册、心跳和状态更新会被拒绝，即使机器共用证书。控制器重启后恢复持久化绑定并重新建立 session。FUTURE 节点接入协议要求同时更新 ctld 和 craned。

创建前查询没有该节点；创建后显示 `State=future`；映射上线后显示 `dynamic_future` 标记。
节点定义和实际主机映射持久化在控制器数据库路径旁的 `.nodes` 文件，控制器重启后恢复。没有任何记录时该文件不存在；文件存在但为空会被视为损坏，控制器拒绝启动。
运行时创建的节点可以用相同的定义写入 `config.yaml`（`state: FUTURE`），重启控制器后按配置文件节点管理并保留绑定；定义不一致时控制器拒绝启动。

替换 FUTURE 节点绑定的实机时，使用 `State=FUTURE` 解除绑定：

```bash
ccontrol update NodeName=future01 State=DRAIN Reason="replace machine"
# 等待作业清理及预留结束，然后停止机器 A 上的 craned
ccontrol update NodeName=future01 State=FUTURE
# 在机器 B 上启动
craned -F compute
```

配置文件定义和运行时创建的 FUTURE 节点均支持此操作。重置后显示 `State=future`，
保留 CPU、内存、socket、feature 和分区成员关系，清除旧实机映射和 session，
再次映射前不计入分区资源。解绑结果会持久化，控制器重启后仍为空闲占位节点。
存在作业分配（包括正在清理的作业）或资源预留时拒绝重置。
旧 craned 在线时同样拒绝重置，需先将其停止，避免其重新抢占占位节点。
对未映射的节点执行重置会被拒绝。重置不保留 drain 状态：新机器映射后节点可调度。

```bash
# 排空节点，等待作业清理及预留结束
ccontrol update NodeName=future01 State=DRAIN Reason="scale-in"
ccontrol delete node NodeName=future[01-02]
# 等价写法
ccontrol delete node future[01-02]
```

删除仅允许运行时创建的节点。存在作业分配或资源预留、或节点的 craned 仍在线时拒绝删除，需先停止 craned；批量请求按节点返回成功与失败原因。节点名也可以使用已绑定实机的 hostname。
删除成功后节点从查询结果和分区成员中消失，资源统计同步更新。配置文件定义的节点不能通过此命令删除。
若需要重新接入该机器，重新创建占位节点并以 `-F` 重启 craned。

#### 创建预留

创建新的资源预留。

```bash
ccontrol create reservation <名称> startTime=<时间> duration=<时长> account=<账户> [partition=<分区>] [nodes=<节点列表>] [nodeCnt=<数量>] [user=<用户名>] [--flex]
```

**参数：**

- **名称**（必需）：预留的名称
- **startTime**（必需）：预留开始时间（格式：YYYY-MM-DDTHH:MM:SS）
- **duration**（必需）：预留时长（格式：HH:MM:SS 或 D-HH:MM:SS）
- **account**（必需）：与预留关联的账户
- **partition**（可选）：从哪个分区预留资源
- **nodes**（可选）：要预留的特定节点（逗号分隔列表）
- **nodeCnt**（可选）：要预留的节点数量（在未指定nodes时使用）
- **user**（可选）：与预留关联的用户
- **flex**（可选，默认 `false`）：允许关联作业提前启动、跨预留结束时间运行，以及使用作业分区内的其他节点。支持 `--flex`、`--flex=true/false` 或 `flex=true/false`，也可通过 update 修改。

FLEX 作业提交时须具有预留访问权限，并遵守现有优先级、分区、账户、QoS、节点和资源约束。
调度时必须保证所选节点能容纳完整请求时长，且不侵入其他预留；FLEX 不保证任意长的
作业都能立即启动，也不会在预留边界迁移运行中的作业。

新启动必须早于预留结束时间。到期后，已分配的 FLEX 作业继续按自身时限运行，预留可以在
这些作业运行期间被删除。手动删除或到期清理预留时，关联的待调度作业会解除预留绑定，
进入 hold，原因显示为 `ReservationDeleted`。作业所有者或管理员解除 hold 后，这些作业按普通
分区资源参与调度。如果作业此前已被管理员 hold，仍只能由管理员解除；在 hold 被修改或解除前，
原因保持为 `ReservationDeleted`。`show reservation` 显示 `Flex`，并对保留的过期预留显示 `State=EXPIRED`。
普通预留仍要求作业的完整时长放入预留窗口，有已分配作业时不能删除。

**示例：**
```bash
# 使用特定节点创建预留
ccontrol create reservation my_reservation startTime=2024-12-01T10:00:00 duration=01:00:00 partition=CPU nodes=crane01,crane02 account=research

# 使用节点数量创建预留
ccontrol create reservation test_reservation startTime=2024-12-01T14:00:00 duration=02:00:00 partition=GPU nodeCnt=2 account=staff user=alice
```

```text
[root@CraneProject CraneSched]# ccontrol create reservation test_reservation duration=01:00:00 partition=test_partition nodes=test_node account=test_account
ERRO[0000] missing required fields: starttime          
ERRO[0000] command execution failed
```

#### 更新预留

仅管理员可以更新已有预留。未指定的属性保持不变；支持修改时间、节点、访问名单和 FLEX，分区不能修改。

每个属性只能指定一次，包括同一属性的别名和不同大小写写法。

```bash
ccontrol update reservationName=<名称> [startTime=<时间>] [endTime=<时间> | duration=<时长>] [nodes=<节点列表>] [account=<名单>] [user=<名单>] [flex=true|false]

ccontrol update reservationName=class duration=03:00:00
ccontrol update reservationName=class flex=false
ccontrol update reservationName=class account=students,teachers user=
ccontrol update reservationName=class nodes=node[1-4]
```

- `startTime` 只能在预留开始前修改，新时间不能早于当前时间。只改开始时间时保留原时长。
- `duration` 表示从预留开始算起的总时长，格式为 `[天-]HH:MM:SS`；不能与 `endTime` 同时指定。结束时间必须晚于开始时间和当前时间，过期预留不能更新。
- `nodes` 替换完整节点列表，不能为空。节点必须存在；预留有明确所属分区时，节点必须属于该分区。不支持按节点数量自动选择或增量节点列表。
- 普通预留不能移除其已分配作业正在使用的节点。FLEX 作业在节点移除后保留实际分配并继续运行，这些节点失去预留保护，但作业仍占用物理资源。节点修改可以使排队作业暂时无法放入新节点列表，这些作业保留排队；控制器重启时仍按当前节点列表和资源容量执行恢复校验，不再满足要求的作业可能恢复失败。同时修改节点和时间时，分别应用对应约束。若同时关闭 FLEX，仍按最终节点列表和时间窗口检查排队及已分配作业。
- `account` / `user` 替换相应完整名单；名称前加 `-` 表示拒绝名单，单个字段不能混用允许和拒绝名单。空值清空该类限制，但用户和账户名单至少保留一项。也接受 `accounts` / `users`。
- 名单更新只影响之后的提交权限校验。已通过该校验的作业保留使用资格，包括排队、运行、重新排队的作业及数组中尚未运行的任务；控制器重启也不会撤销该资格。如需停止已有作业，管理员须另行取消。与 Slurm 不同，将已有作业的用户或账户移出允许名单或加入拒绝名单，不会导致更新被拒绝。
- 缩短普通预留窗口时，检查排队作业的时限、BeginTime 以及已分配作业的结束时间，不重新检查排队作业的节点要求，同时修改节点时也遵循此规则。关闭 FLEX 时，还会按最终预留检查排队作业的节点限制与资源容量，以及已分配作业的实际节点。错误包含冲突作业编号。
- 时间修改不能与其他预留或不属于本预留实例的运行作业冲突。新增节点不能有与更新后时间窗口重叠的其他预留或任何运行作业，包括本 FLEX 预留的作业；错误包含冲突预留名称或作业编号以及节点名。校验失败时不应用任何字段；成功更新保留原预留身份和作业绑定，重启后恢复更新后的节点列表。

Slurm 适配支持 `scontrol update ReservationName=class Duration=180 Flags=FLEX`，
其中纯数字 Duration 的单位为分钟；`Flags=-FLEX` 可关闭 FLEX。
`Flags=+FLEX`、`Flags+=FLEX` 和 `Flags-=FLEX` 也可使用。访问名单目前只支持完整允许名单替换，
不支持 Slurm 的 `Users+=` / `Users-=`、带正负前缀的增量名单或相对时长修改。`Nodes=<节点列表>` 替换完整节点列表，不支持 `Nodes+=` / `Nodes-=`。

#### 删除预留

删除现有预留。

```bash
ccontrol delete reservation <名称>
```

**示例：**
```bash
ccontrol delete reservation my_reservation
```

```text
[root@CraneProject CraneSched]# ccontrol delete reservation test_reservation
ERRO[0000] Failed to delete reservation: Reservation test_reservation not found.
ERRO[0000]
ERRO[0000] command execution failed
```

### Reset 命令（高级运维）

仅管理员可用，主要用于集群初次安装、升级恢复等运维场景，一般不在日常运行中使用。

```bash
ccontrol reset <子命令> [值]
```

| 子命令 | 说明 |
| --- | --- |
| `next-job-id [值]` | 设置下一个作业 ID（省略时默认为 `1`），同时重置作业步 ID 计数器 |
| `next-job-db-id [值]` | 设置下一个内部作业数据库 ID（省略时默认为 `1`） |
| `next-step-db-id` | 将全局作业步数据库 ID 重置为 `1`，并清空各作业的步 ID 计数器 |
| `partition-acl` | 将所有分区的允许/拒绝账户列表恢复为已加载配置的默认值 |
| `job-history` | 清空嵌入式数据库（EmbeddedDB）中的作业与作业步记录（不影响 MongoDB） |

!!! note "关于 `next-job-db-id` 的说明"
    `next-job-db-id` 主要用于初次安装或重建空白嵌入式数据库后恢复计数。在已有活跃作业或历史记录的集群中，原则上**不应将其调小**（新值应大于已有最大 `job_db_id`），否则可能引起记录冲突或历史查询异常；省略数值参数会默认重置为 `1`。服务端保留调小能力仅面向极特殊运维场景。

## JSON 输出

所有命令都支持使用 `--json` 标志输出JSON格式：

```bash
ccontrol --json show node
ccontrol --json show partition CPU
ccontrol --json show job 12345
```

这对脚本编写和自动化非常有用。

## 权限要求

不同操作需要不同的权限级别：

| 操作 | 所需权限 |
|------|---------|
| Show 命令 | 用户可查看自己的作业；管理员可查看所有 |
| Show reservation | 所有已注册的 Crane 用户，无需具有该预留的使用权限 |
| Update node | 仅管理员 |
| Update partition | 仅管理员 |
| Update reservation | 仅管理员 |
| Update job | 作业所有者或管理员 |
| Hold/Release job | 作业所有者或管理员 |
| Create reservation | 管理员或授权用户 |
| Delete reservation | 预留创建者或管理员 |
| Reset 命令 | 仅管理员（高级运维） |

## 使用场景

### 节点维护

```bash
# 排空节点进行维护
ccontrol update nodename=crane01 state=drain reason="硬件升级"

# 维护后恢复节点
ccontrol update nodename=crane01 state=resume
```

### 作业优先级管理

```bash
# 提高紧急作业的优先级
ccontrol update jobid=1234 priority=1000

# 延长长时间运行作业的时间限制
ccontrol update jobid=1234 timelimit=10:00:00
```

### 资源预留

```bash
# 为计划的维护窗口预留节点
ccontrol create reservation maint_window startTime=2024-12-15T02:00:00 duration=04:00:00 partition=ALL nodes=crane[01-10] account=admin

# 不再需要时删除预留
ccontrol delete reservation maint_window
```

## 相关命令

- [cinfo](cinfo.md) - 查看集群资源状态
- [cqueue](cqueue.md) - 查看作业队列
- [cacctmgr](cacctmgr.md) - 管理账户和用户
- [cbatch](cbatch.md) - 提交批处理作业
- [ccancel](ccancel.md) - 取消作业
