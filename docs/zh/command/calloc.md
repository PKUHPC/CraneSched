# calloc - 分配资源并创建交互式 Shell

**calloc 申请计算资源，并在提交节点启动用户的默认 shell。**

calloc 必须在运行 `cfored` 的节点上启动。shell 中设置了 `CRANE_JOB_ID`，可使用 `crun` 在已分配的计算节点上执行任务。

标准输入为管道或重定向文件时，calloc 启动非交互 shell，从标准输入读取命令。例如：

```bash
printf 'crun hostname\n' | calloc -N 1 -c 1 -t 0:3:0
```

shell 退出、启动失败或返回错误时都会释放分配。shell 出错时，calloc 在完成释放握手后以非零状态退出。

向 calloc 发送 `SIGTERM` 或 `SIGHUP` 会终止本地 shell 并释放分配。信号会转发给 shell 所在进程组；若 shell 两秒内未退出，则强制终止该进程组。取消过程中 shell 提前退出时，也会在释放握手前强制终止同组的剩余进程。

!!! tip
    退出 calloc shell 将终止分配并释放资源。

## 命令行选项

### 资源规格
- **-N, --nodes uint32**: 要分配的节点数量（默认：1）
- **-c, --cpus-per-task float**: 每个任务所需的 CPU 核心数，最小值为 0.02，默认值为 1。
- **--ntasks-per-node uint32**: 每个节点的任务数量（默认：1）
- **--mem string**: 每个节点的最大内存。支持 GB（G，g）、MB（M，m）、KB（K，k）和字节（B），默认单位是 MB
- **--gres string**: 每个节点所需的通用资源，例如 `gpu:a100:1` 或 `gpu:1`；省略数量时为 1，`none` 仅清除 `--gres` 这一来源的请求，不会清除单独的 `--gpus-per-node` 请求。详见 [GRES 请求与继承](../reference/job_steps.md#gres)。
- **--L, --licenses**: 作业要使用的许可证，格式：`lic1:2,lic2:4`或`lic1:2|lic2:4`

### 作业信息
- **-J, --job-name string**: 作业名称
- **-A, --account string**: 提交作业的账户
- **-p, --partition string**: 请求的分区
- **-q, --qos string**: 作业使用的服务质量（QoS）
- **-t, --time string**: 时间限制，格式：`[day-]hours:minutes:seconds`（如 `5-0:0:1` 表示 5 天 1 秒，或 `10:1:2` 表示 10 小时 1 分钟 2 秒）
- **--comment string**: 作业注释
- **--deadline string**：每个任务的截止时间

### 节点选择
- **-w, --nodelist string**: 要分配的节点（逗号分隔的列表）
- **-x, --exclude string**: 从分配中排除特定节点（逗号分隔的列表）

### 环境变量
- **--get-user-env**: 加载用户的登录环境变量
- **--export string**: 传播环境变量

### 调度选项
- **-d, --dependency string**: 作业依赖关系。格式：`<type>:<job_id>[+<delay>][:<job_id>][,<type>:<job_id>[:<job_id>]]` 或 `<type>:<job_id>[:<job_id>][?<type>:<job_id>[:<job_id>]]`。支持的类型：`after`、`afterok`、`afternotok`、`afterany`。**注意**：`<delay>` 必须使用带单位的时间格式（如 `10s`、`5m`、`2h`），不要使用 `HH:MM:SS` 格式，因为 `:` 是作业 ID 分隔符。详见 [作业依赖](../reference/job_dependency.md)
- **--exclusive**: 请求独占节点资源
- **-H, --hold**: 以挂起状态提交作业
- **-r, --reservation string**: 使用预留资源

### 邮件通知
- **--mail-type string**: 当特定事件发生时，向用户发送邮件通知。支持的值：`NONE`、`BEGIN`、`END`、`FAIL`、`TIMELIMIT`、`ALL`（默认：`NONE`）
- **--mail-user string**: 通知接收者的邮件地址

### 其他选项
- **-D, --chdir string**: 作业的工作目录
- **--extra-attr string**: 作业的额外属性（JSON 格式）
- **--debug-level string**: 调试级别：`trace`、`debug`、`info`（默认：`info`）
- **-C, --config string**: 配置文件路径（默认：`/etc/crane/config.yaml`）
- **-h, --help**: 显示帮助信息
- **-v, --version**: 显示 calloc 版本
- **--signal**: 发送信号给作业

## 使用示例

### 帮助信息

显示帮助：
```bash
calloc -h
```

```text
[cranetest@crane01 ~]$ calloc -h
Allocate resource and create terminal

Usage:
  calloc [flags]

Flags:
  -A, --account string           Account used for the job
  -D, --chdir string             Working directory of the job
      --comment string           Comment of the job
  -C, --config string            Path to configuration file (default "/etc/crane/config.yaml")
  -c, --cpus-per-task float      CPU cores per task (minimum 0.02) (default 1)
      --debug-level string       Available debug level: trace, debug, info (default "info")
  -d, --dependency string        Conditions for job to execute
  -x, --exclude string           Exclude specific nodes from allocating (commas separated list)
      --exclusive                Exclusive node resources
      --export string            Propagate environment variables
      --extra-attr string        Extra attributes of the job (in JSON format)
      --get-user-env             Load login environment variables of the user
      --gpus-per-node string     Gpus required per node, format: [type:]<number>[,[type:]<number>...]. eg: "4" or "a100:1,volta:1"
      --gres string              Gres required per node,format: "gpu:a100:1" or "gpu:1"
  -h, --help                     help for calloc
  -H, --hold                     Hold the job until it is released
  -J, --job-name string          Name of job
  -L, --licenses string          Licenses used for the job
      --mail-type string         Notify user by mail when certain events occur, supported values: NONE, BEGIN, END, FAIL, TIMELIMIT, ALL (default is NONE)
      --mail-user string         Mail address of the notification receiver
      --mem string               Maximum amount of real memory, support GB(G, g), MB(M, m), KB(K, k) and Bytes(B), default unit is MB
      --mem-per-cpu string       Maximum amount of real memory per CPU, support GB(G, g), MB(M, m), KB(K, k) and Bytes(B), default unit is MB
  -w, --nodelist string          Nodes to be allocated to the job (commas separated list)
  -N, --nodes uint32             Number of nodes on which to run (default 1)
      --ntasks-per-node uint32   Number of tasks to invoke on each node (default 1)
  -p, --partition string         Partition requested
  -q, --qos string               QoS used for the job
  -Q, --quiet                    Quiet mode (suppress informational messages)
  -r, --reservation string       Use reserved resources
  -s, --signal string            Send signal when time limit within time seconds, format: [{R}:]<sig_num>[@sig_time]
  -t, --time string              Time limit, format: "day-hours:minutes:seconds" 5-0:0:1 for 5 days, 1 second or "hours:minutes:seconds" 10:1:2 for 10 hours, 1 minute, 2 seconds
  -v, --version                  version for calloc
      --wckey string             Wckey of the job
```

### 基本资源分配

在 CPU 分区分配 2 个节点，每个节点 1 个 CPU 核心和 200M 内存：
```bash
calloc -c 1 --mem 200M -p CPU -N 2
```

**运行结果：**

```text
[cranetest@crane01 ~]$ calloc -c 1 --mem 200M -p CPU -N 2
Task id allocated: 30688
Allocated craned nodes: crane[01-02].
```
```text
[cranetest@crane01 ~]$ exit
exit
Task completed.
```
### 指定账户和节点列表

在 GPU 分区分配 1 个节点，每个节点 2 个任务，使用特定账户和节点列表：
```bash
calloc -A acct-test --ntasks-per-node 2 -w crane02,crane03 -p GPU -N 1
```

**运行结果：**
```text
[cranetest@crane01 ~]$ calloc -A acct-test --ntasks-per-node 2 -w crane02,crane03 -p GPU -N 1
Task id allocated: 30736
Allocated craned nodes: crane03.
```

```text
[cranetest@crane01 ~]$ exit
exit
Task completed.
```
### 时间限制和 QoS

使用时间限制和特定 QoS 分配资源：
```bash
calloc --mem 200M -p CPU -q test-qos -t 00:25:25
```
```text
[cranetest@crane01 ~]$ calloc --mem 200M -p CPU -q test-qos -t 00:25:25
Task id allocated: 30737
Allocated craned nodes: crane02.
```
```text
[cranetest@crane01 ~]$ exit
exit
Task completed.
```
### 工作目录

指定工作目录：
```bash
calloc -D /path
```
```text
[root@cranetest01 zhouhao]# calloc -D /nfs/home/zhouhao/test --debug-level trace --export ALL
Task id allocated: 208
Allocated craned nodes: cranetest02.
Oct 12 15:56:04.488 [TRAC] Pgrp: 6419
Oct 12 15:56:04.488 [TRAC] IsForeground: true
Oct 12 15:56:04.488 [TRAC] Proc.Pid: 6426
Oct 12 15:56:04.489 [TRAC] Proc.Pgid: 6426
[root@cranetest01 zhouhao]# exit
exit
```
### 调试级别

设置调试级别为 trace：
```bash
calloc --debug-level trace
```
```text
[root@cranetest01 zhouhao]# calloc -D /nfs/home/zhouhao/test --debug-level trace --export ALL
Task id allocated: 208
Allocated craned nodes: cranetest02.
Oct 12 15:56:04.488 [TRAC] Pgrp: 6419
Oct 12 15:56:04.488 [TRAC] IsForeground: true
Oct 12 15:56:04.488 [TRAC] Proc.Pid: 6426
Oct 12 15:56:04.489 [TRAC] Proc.Pgid: 6426
[root@cranetest01 zhouhao]# exit
exit
```
### 排除节点

从分配中排除特定节点：
```bash
calloc -x cranetest02
```
```text
[zhouhao@cranetest02 zhouhao]# calloc -A ROOT -x cranetest02 -J test_calloc -N 2 --ntasks-per-node 2 -t 00:25:00 --get-user-env
Task id allocated: 184
Allocated craned nodes: cranetest[03-04].
```

### 用户环境

加载用户的登录环境：
```bash
calloc --get-user-env
```
```text
[zhouhao@cranetest02 zhouhao]# calloc -A ROOT -x cranetest02 -J test_calloc -N 2 --ntasks-per-node 2 -t 00:25:00 --get-user-env
Task id allocated: 184
Allocated craned nodes: cranetest[03-04].
```

### 作业名称

指定作业名称：
```bash
calloc -J job_name
```

```text
[root@cranetest01 zhouhao]# calloc -A ROOT -x cranetest02 -J test_calloc -N 2 --ntasks-per-node 2 -t 00:25:00 --get-user-env
Task id allocated: 184
Allocated craned nodes: cranetest[03-04].
```

## 高级功能

### 独占节点

请求独占访问节点：
```bash
calloc --exclusive -N 2 -p CPU
```

### 挂起作业

以挂起状态提交作业（需要手动释放）：
```bash
calloc --hold -N 1 -p GPU
```

稍后使用 `ccontrol release <job_id>` 释放作业。

### 使用预留

从预留资源分配：
```bash
calloc -r my_reservation -N 2
```

### 邮件通知

接收作业事件的电子邮件通知：
```bash
calloc --mail-type=ALL --mail-user=user@example.com -N 1 -p CPU
```

### GPU 分配

分配 GPU 资源：
```bash
calloc --gres=gpu:a100:2 -N 1 -p GPU
```

### Signal信号

申请交互式分配时，使用 `--signal` 请求鹤思在分配达到时间限制前发送信号。下面的命令申请 30 分钟的分配，并请求提前 2 分钟发送 `USR1`。

```bash
calloc --time=00:30:00 --signal=USR1@120 -N 1 -p CPU
```

信号可以写名称或编号。`@seconds` 指定提前秒数，取值为 0–65535 的整数。`--signal=USR1` 默认提前 60 秒。省略整个选项时，鹤思不会额外发送提前通知信号。

## 交互式使用

calloc 分配资源后，会在提交节点启动新 shell。您可以：

1. **使用 `crun` 在计算节点上运行命令**
2. **通过 SSH 访问所有分配的节点**
3. **使用环境变量** `CRANE_JOB_ID` 查看分配的作业 ID
4. **在分配的节点上运行并行任务**

**示例会话：**
```bash
# 开始分配
$ calloc -N 2 -c 4 -p CPU

# 现在在分配的 shell 中
$ hostname
crane01

$ echo $CRANE_JOB_ID
42

# 在所有节点上运行命令
$ for node in crane01 crane02; do ssh $node hostname; done
crane01
crane02

# 退出以释放资源
$ exit
```

## 重要说明

1. **cfored 要求**：calloc 必须在运行 `cfored` 的节点上运行

2. **资源释放**：正常结束 calloc 会话会释放分配，作业记录为 `Completed`，`cacct` 的退出码为 `0:0`（JSON 原始值为 `0`）。这是分配会话的完成状态；会话内 `crun` 作业步的结果需单独查询。取消、超时或启动失败仍按各自原因记录。见[退出代码](../reference/exit_code.md)。

3. **交互性质**：与 `cbatch` 不同，calloc 提供用于即时工作的交互式 shell

4. **节点访问**：在分配期间，您可以通过 SSH 访问所有分配的节点

5. **嵌套执行**：您可以在 calloc 分配中运行 `crun` 以继承其资源

## 与其他命令的比较

| 命令 | 类型 | 用途 |
|------|------|------|
| **calloc** | 交互式分配 | 申请资源并启动本地 shell |
| **crun** | 交互式执行 | 交互式运行特定程序 |
| **cbatch** | 批处理提交 | 提交脚本以供稍后执行 |

## 另请参阅

- [crun](crun.md) - 运行交互式任务
- [cbatch](cbatch.md) - 提交批处理作业
- [cqueue](cqueue.md) - 查看作业队列
- [ccancel](ccancel.md) - 取消作业
