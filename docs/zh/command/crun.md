# crun 提交交互式任务

crun使用命令行指定的参数申请资源并在计算节点启动指定的任务，用户的输入将被转发到计算节点上对应的任务，任务的输出将被转发回用户终端。crun需要在有cfored运行的节点上启动。

crun可以运行在两种模式下：

- **作业模式**：在现有作业之外执行时创建新的作业分配
- **作业步模式**：在作业分配内执行时（例如在calloc中）创建作业步

系统通过检查`CRANE_JOB_ID`环境变量自动检测运行模式。

## 选项

**-h, --help**

:   **适用于：** `作业`, `作业步`
显示crun命令的帮助信息。

**-v, --version**

:   **适用于：** `作业`, `作业步`  
显示crun版本信息。

**-C, --config=&lt;path&gt;**

:   **适用于：** `作业`, `作业步`  
配置文件路径。默认值："/etc/crane/config.yaml"。

**--debug-level=&lt;level&gt;**

:   **适用于：** `作业`, `作业步`  
设置调试输出级别。可用级别：trace、debug、info。默认值："info"。

**--deadline string**

:   作业的截止时间
 
**--mpi=<type>**

:   **适用于：** `作业`, `作业步`  
选择 MPI 集成方式。当前支持的取值：`pmix`、`pmi2`。设置为 `pmix` 时，CraneSched 将作为进程管理器，通过内置 PMIx 服务端为 MPI 进程分配 rank/namespace 并完成 modex/fence，无需 `mpirun`。
注意：若本集群未启用 PMIx 支持，将报错 “PMIx support is not compiled in.”  
PMI-2 的客户端安装、Intel MPI 配置和支持边界见 [PMI-2 直接启动](../deployment/configuration/pmi2.md)。
详见《PMIx 使用指南》：../deployment/configuration/pmix.md
**-N, --nodes=&lt;num&gt;**

:   **适用于：** `作业`, `作业步`  
运行所需的节点数量。默认值：1。

**-c, --cpus-per-task=&lt;ncpus&gt;**

:   **适用于：** `作业`, `作业步`  
每个任务所需的CPU数量。如果任务是多线程的并且需要多个CPU以获得最佳性能，此选项可能很有用。默认值：1。

**--cpu-bind=&lt;mode&gt;**

:   **适用于：** `作业`, `作业步`

设置每个 task 的初始 CPU 亲和性，支持 `threads` 和 `none`。

- `threads` 将 task 绑定到它获配的 OS 逻辑 CPU IDs。task 分到多个 CPU 时，可以在该集合内运行，不会将应用的每个线程分别固定到某个 CPU。
- `none` 跳过额外的亲和性设置，保留现有 cgroup 限制和继承的 affinity。
- 添加 `verbose` 可输出绑定策略、是否实际执行绑定、已分配和实际生效的 CPU 集合，例如 `--cpu-bind=verbose,threads`。`quiet` 不输出该报告，是默认诊断方式。必须指定一个模式，最多附带一个修饰符。

普通 native `crun` step 默认采用 `threads`，包括容器 job 下的普通 `crun` step。默认和显式指定 `threads` 的行为一致：task 有已分配的 CPU IDs 就按这些 IDs 绑定；小数 CPU 或没有具体 CPU IDs 的 task 跳过绑定，沿用现有 cgroup 限制，不影响其他 task 的绑定。`--cpu-bind=threads` 不增加 CPU 分配要求，也不拒绝小数 CPU 请求。

节点配置 `cpu: N` 对应 OS 逻辑 CPU IDs `0..N-1`，按可用 ID 升序分配。CPU ID 顺序不代表物理核心或 NUMA 邻近关系。绑定失败或读回的 affinity 与分配不符时，会阻止 task 启动，不会自动替换成其他 CPU。

External launcher step 接受已支持的 `--cpu-bind` 参数值，但忽略绑定模式和 `verbose` 修饰符，保留继承的 affinity 和父 job 的 cgroup 限制。通过 `--external-launcher` 或 `SLURM_EXTERNAL_LAUNCHER` 启用时行为相同。

真正由容器运行时启动的任务当前忽略 CPU binding 策略，继续使用已有资源限制；即使请求携带 `threads`，也不保证执行了绑核。`cores`、`sockets`、`ldoms`、`map_cpu`、`mask_cpu` 等模式暂不支持；与尚未支持的 distribution 或 CPU shape 参数组合时会报错。请使用配套版本的 CraneSched 组件；本功能暂不与旧组件协商支持能力。

亲和性在 task prolog 和用户程序执行前设置，后续子进程及线程会继承该设置。应用仍可在 cgroup 允许范围内修改自身 affinity。此参数不承诺物理 core 独占或 NUMA 内存放置。在 cgroup v2 下，各 task 继承 step 的有效 cpuset。使用 `none` 时，同一 step 的 task 可以使用相同的 CPU；使用 `threads` 时，每个 task 启动时绑定到自己分配的 CPU，随后可以在 step 允许的范围内自行改绑。

**--ntasks-per-node=&lt;ntasks&gt;**

:   **适用于：** `作业`, `作业步`  
请求在每个节点上调用ntasks个任务。如果与--nodes选项一起使用，--ntasks选项将被视为作业的最大任务数。这意味着将至少调用ntasks-per-node *
nodes个任务，或ntasks个任务，以较小者为准。默认值：1。

**--mem=&lt;size&gt;**

:   **适用于：** `作业`, `作业步`  
每个节点所需的最大实际内存量。支持不同单位：GB(G, g)、MB(M, m)、KB(K, k)和Bytes(B)。默认单位是MB。

**-t, --time=&lt;time&gt;**

:   **适用于：** `作业`, `作业步`  
设置作业分配的总运行时间限制。时间格式为"[day-]hours:minutes:seconds"。例如，"5-0:0:1"表示5天1秒，或"10:1:2"表示10小时1分钟2秒。

**--gres=&lt;list&gt;**

:   **适用于：** `作业`, `作业步`  
指定每个节点所需的通用资源，例如 `gpu:a100:1` 或 `gpu:1`；省略数量时为 1。COMMON 步骤（非 external-launcher 模式）仅在 `--gres`、`--gpus-per-node`、`SLURM_GRES` 和 `SLURM_GPUS_PER_NODE` 均未指定时继承父作业请求。来源选值与资源合并后显式为空的请求不继承；`--gres=none` 不会清除另一个 GPU alias 选项。详见 [GRES 请求与继承](../reference/job_steps.md#gres)。

**-w, --nodelist=&lt;host1,host2,...&gt;**

:   **适用于：** `作业`, `作业步`  
请求特定的节点列表。列表可以指定为以逗号分隔的节点名称列表。

**-x, --exclude=&lt;host1,host2,...&gt;**

:   **适用于：** `作业`, `作业步`  
明确从授予作业的资源中排除某些节点。列表可以指定为以逗号分隔的节点名称列表。

**-p, --partition=&lt;partition_name&gt;**

:   **适用于：** `作业`  
为资源分配请求特定分区。如果未指定，将使用默认分区。

**-A, --account=&lt;account&gt;**

:   **适用于：** `作业`  
将此作业使用的资源计入指定账户。账户是一个任意字符串。

**-q, --qos=&lt;qos&gt;**

:   **适用于：** `作业`  
为作业请求特定的服务质量（QoS）。QoS值由系统管理员定义。

**--exclusive**

:   **适用于：** `作业`  
作业分配不能与其他正在运行的作业共享节点。

**-H, --hold**

:   **适用于：** `作业`  
以暂挂状态提交作业。暂挂的作业在用户或管理员使用ccontrol release命令明确释放之前不会被调度执行。

**-r, --reservation=&lt;reservation_name&gt;**

:   **适用于：** `作业`  
从指定的预留中为作业分配资源。

**-J, --job-name=&lt;jobname&gt;**

:   **适用于：** `作业`, `作业步`  
为作业分配指定名称。指定的名称将与作业ID一起出现在cqueue的输出中。

**-L, --licenses=&lt;license&gt;**

:   **适用于：** `作业`, `作业步`  
指定作业所需的许可证。格式："license1:count1,license2:count2"或"license1:count1|license2:count2"。例如："matlab:2,ansys:1"。

**--wckey=&lt;wckey&gt;**

:   **适用于：** `作业`, `作业步`  
为作业指定工作负载特征键。这是一个任意字符串，可用于跟踪作业组。

**--comment=&lt;string&gt;**

:   **适用于：** `作业`, `作业步`  
作业的任意备注字符串。

**-D, --chdir=&lt;directory&gt;**

:   **适用于：** `作业`, `作业步`  
在执行开始之前将任务的工作目录设置为directory。路径可以是绝对路径或相对路径。

**-d, --dependency=&lt;string&gt;**

:   **适用于：** `作业`  
作业依赖关系。格式：`<type>:<job_id>[+<delay>][:<job_id>][,<type>:<job_id>[:<job_id>]]` 或 `<type>:<job_id>[:<job_id>][?<type>:<job_id>[:<job_id>]]`。支持的类型：`after`、`afterok`、`afternotok`、`afterany`。**注意**：`<delay>` 必须使用带单位的时间格式（如 `10s`、`5m`、`2h`），不要使用 `HH:MM:SS` 格式，因为 `:` 是作业 ID 分隔符。详见 [作业依赖](../reference/job_dependency.md)。

**--export=&lt;environment&gt;**

:   **适用于：** `作业`, `作业步`  
指定要导出到任务环境的环境变量。选项包括"ALL"（导出所有环境变量）、"NONE"（不导出环境变量）或以逗号分隔的变量名称列表。

**--get-user-env**

:   **适用于：** `作业`, `作业步`  
将用户的登录环境变量加载到任务环境中。

**--extra-attr=&lt;json&gt;**

:   **适用于：** `作业`, `作业步`  
以JSON格式指定作业的额外属性。

**-i, --input=&lt;mode&gt;**

:   **适用于：** `作业`, `作业步`  
指定如何重定向标准输入。选项为"all"（将标准输入重定向到所有任务）或"none"（不重定向标准输入）。默认值："all"。

**--pty**

:   **适用于：** `作业`, `作业步`  
在伪终端模式下执行任务。这允许正确处理交互式程序。

**--x11**

:   **适用于：** `作业`, `作业步`  
为作业启用X11支持。如果未与--x11-forwarding一起使用，则使用直接X11转发（不安全）。默认值为false。

**--x11-forwarding**

:   **适用于：** `作业`, `作业步`  
通过CraneSched启用安全X11转发。默认值为false。

**--mail-type=&lt;type&gt;**

:   **适用于：** `作业`, `作业步`  
当发生某些事件类型时通过电子邮件通知用户。有效的类型值为NONE、BEGIN、END、FAIL、TIMELIMIT和ALL（等同于BEGIN、END、FAIL和TIMELIMIT）。可以在以逗号分隔的列表中指定多个类型值。默认值：NONE。

**--mail-user=&lt;email&gt;**

:   **适用于：** `作业`, `作业步`  
如果指定了--mail-type，则接收作业状态通知的电子邮件地址。

**--signal=&lt;signal&gt;[@seconds]**

:   **适用于：** `作业`  
用 `crun` 创建新作业时，使用 `--signal` 请求鹤思在作业达到时间限制前发送信号。下面的命令给作业设置 30 分钟的时限，并请求提前 2 分钟发送 `USR1`。

```bash
crun --time=00:30:00 --signal=USR1@120 ./my_program
```

信号可以写名称或编号。`@seconds` 指定提前秒数，取值为 0–65535 的整数。`--signal=USR1` 默认提前 60 秒。通过 `calloc` 取得分配后再运行 `crun` 时，请在 `calloc` 命令上设置此选项。

**--external-launcher**

:   **适用于：** `作业步`
为 Hydra 等外部 MPI 启动器创建作业步。必须在已有分配内使用（设置了 `CRANE_JOB_ID`）。每个已分配节点启动一个启动器任务，允许它访问该节点上父作业的完整资源分配；启动器自行创建实际 MPI rank。此步骤不会扣减普通作业步的可用资源，因此使用者需避免与其他步骤争用资源。它不是设置 MPI rank 数量的选项。

    在作业步模式下，也可通过环境变量 `SLURM_EXTERNAL_LAUNCHER` 启用：去除首尾空白并忽略大小写后，空值、`0`、`false`、`no` 均不启用，其余值启用。显式传入 `--external-launcher` 仍会启用。使用 Slurm 兼容入口时，`cwrapper srun --external-launcher ...` 会传递该选项。详见[作业步](../reference/job_steps.md)。

## 作业模式 vs 作业步模式

### 作业模式

当`crun`在现有作业分配**之外**执行时（环境中没有`CRANE_JOB_ID`），它会创建新作业：

- 所有选项都可用
- 创建新的资源分配
- 需要分区、账户和QoS规范（或默认值）

### 作业步模式

当`crun`在现有作业分配**内**执行时（例如在calloc内），它会自动作为作业步运行：

**自动检测：**

- 如果设置了`CRANE_JOB_ID` → 作为该作业内的作业步运行

- 如果未设置`CRANE_JOB_ID` → 作为新的独立作业运行

**资源行为：**

- 作业步使用父作业分配的资源
- 可以指定节点子集、不同的CPU数量等
- 资源必须在父作业的分配范围内可用

**继承的属性：**

作业步自动从父作业继承：

- 分区（`-p/--partition`）
- 账户（`-A/--account`）
- QoS（`-q/--qos`）
- 用户/组

标记为"适用于：`作业`"的选项在作业步模式下不能被覆盖，如果指定将被忽略。

## 使用示例

### 作业模式示例

**分配资源并运行bash：**

在CPU分区，申请两个节点，一个CPU核心，200M内存，并运行bash程序：

```bash
$ crun -c 1 --mem 200M -p CPU -N 2 /usr/bin/bash
pwd
/work
hostname
crane01
crane02
exit
```

**排除特定节点：**

申请一个节点，且节点不能是crane01、crane02，任务名称为testjob，运行时间限制为0:25:25，并运行bash程序：

```bash
$ crun -N 1 -x crane01,crane02 -J testjob -t 0:25:25 /usr/bin/bash
pwd
/work
hostname
crane03
exit
```

**指定节点列表：**

在GPU分区申请一个节点和200M运行内存，节点只能在crane02、crane03中选择，并运行bash程序：

```bash
$ crun -p GPU --mem 200M -w crane02,crane03 /usr/bin/bash
pwd 
/work
hostname
crane02
exit

```

**带账户、QoS和环境设置：**

```bash
$ crun -A ROOT -J test_crun -x crane03 --get-user-env --ntasks-per-node 2 -q test_qos -t 00:20:00 /usr/bin/bash
Task id allocated: 188, waiting resources.
Allocated craned nodes: crane02
Task io forward ready, waiting input.
pwd
/work
hostname
crane02
```

**带工作目录和调试级别：**

```bash
$ crun -D /path --debug-level trace --export ALL /usr/bin/bash
Oct 12 16:08:28.856 [TRAC] Sending Task Req to Cfored
Oct 12 16:08:28.858 [TRAC] Waiting TaskId
Task id allocated: 1, waiting resources.
Oct 12 16:08:29.172 [TRAC] Waiting Res Alloc
Allocated craned nodes: crane02
Task io forward ready, waiting input.
pwd
/path
hostname
crane02
exit
```

**在特定节点上运行：**

```bash
$ crun -w crane04 /usr/bin/bash
Task id allocated: 1, waiting resources.
Allocated craned nodes: crane04
Task io forward ready, waiting input.
hostname
crane04
```

**X11转发：**

```bash
# 运行X11应用程序
$ crun --x11 xclock
```

**独占模式：**

请求对分配节点的独占访问，防止其他作业共享：

```bash
$ crun --exclusive -N 2 /usr/bin/bash
```

**暂挂模式：**

以暂挂状态提交作业，防止其在手动释放前启动：

```bash
$ crun --hold -c 4 /usr/bin/bash
# 稍后使用以下命令释放: ccontrol release <job_id>
```

**预留资源：**

使用预留资源运行作业：

```bash
$ crun -r my_reservation /usr/bin/bash
```

**邮件通知：**

接收作业事件的邮件通知：

```bash
$ crun --mail-type=END --mail-user=user@example.com -c 4 /usr/bin/bash
```

**作业备注：**

为作业添加描述性备注：

```bash
$ crun --comment "测试新算法" -c 8 /usr/bin/python script.py
```

### 作业步模式示例

**在calloc任务内嵌套启动：**

crun可以在calloc任务内嵌套启动，将自动继承calloc任务的所有资源。不需要指定分区、账户或QoS：

```bash
$ calloc -N=2 -c=1 --mem 500M --ntasks-per-node 1
Task id allocated: 1
Allocated craned nodes: crane[02-03].
$ crun echo $CRANE_PARTITION
CPU
CPU
$ crun echo $CRANE_MEM_PER_NODE
500
500
$ crun hostname
crane03
crane02
```

**基本作业步执行：**

```bash
# 首先分配资源
calloc -N 2 -c 8 -p CPU -A myaccount

# 在分配内运行作业步（无需指定分区/账户）
crun -N 1 -c 4 ./task1
crun -N 1 -c 4 ./task2
crun -N 2 -c 2 ./task3
```

**多个并发作业步：**

```bash
# 在calloc分配中
crun -N 1 ./long_running_task &
crun -N 1 ./another_task &
wait
```

**具有特定资源的作业步：**

```bash
# 在具有4个节点的calloc分配内
crun -N 2 -c 8 --mem 4G ./memory_intensive_task
crun -w crane01,crane02 ./specific_node_task
```

**监控作业步：**

```bash
# 在另一个终端中
cqueue --step -j $CRANE_JOB_ID
ccontrol show step $CRANE_JOB_ID.2
```

## 向程序传递参数

向crun启动的程序传递参数：

```bash
# 使用双破折号
crun -c 1 -- your_program --your_args

# 使用引号
crun -c 1 "your_program --your_args"
```

## MPI/PMIx 相关环境变量

- `CRANE_PMIX_FENCE=ring|tree`  
  选择 PMIx fence（屏障同步）算法。`ring` 适合小规模（低延迟），`tree` 适合大规模（默认）。例如：
  ```bash
  export CRANE_PMIX_FENCE=ring
  crun --nodes=4 --ntasks-per-node=4 --mpi=pmix ./my_program
  ```

- `CRANE_PMIX_DIRECT_CONN_UCX=true|false`  
  启用基于 UCX 的 PMIx 直连模式，让 PMIx 元数据交换（modex、fence）经由 UCX 传输以降低延迟。需要 CraneSched 构建时设置 `CRANE_ENABLE_UCX=ON` 并找到兼容的 UCX 开发包。例如：
  ```bash
  export CRANE_PMIX_DIRECT_CONN_UCX=true
  crun --nodes=16 --ntasks-per-node=8 --mpi=pmix ./my_program
  ```

更多说明与规模化示例参见《PMIx 使用指南》：../deployment/configuration/pmix.md

## 相关命令

- [calloc](calloc.md) - 分配资源供交互式使用
- [cbatch](cbatch.md) - 提交批处理作业
- [ccancel](ccancel.md) - 取消作业和作业步
- [cqueue](cqueue.md) - 查看作业队列和作业步
- [ccontrol](ccontrol.md) - 控制和查询作业/作业步
