# cqueue 查看作业队列

cqueue显示队列中的作业和作业步信息。默认情况下，它显示作业信息，包括pending、running和其他状态。使用`-s/--step`选项可以查询作业步信息。

查看集群中所有队列的作业信息：

```bash
cqueue
```

## 查询可见性

命令行、备注等私有字段受查询权限限制，文本输出为 `<restricted>`；JSON 保留字段类型，并通过 `query_visibility` 标明可见性。非 TLS 查询只返回公开摘要，即使查询自己的作业也如此。筛选用户或 Job ID 不会提升权限，详见 [ccontrol](ccontrol.md)。资源字段的 `unknown` 则表示缺少历史数据，与权限限制不同，见 [cacct](cacct.md)。

## 选项

**-R, --reservation=&lt;name1,name2,...&gt;**

:   按预约名称筛选作业，多个名称之间为“或”关系，与其他过滤条件组合使用。
匹配作业当前记录的预约名称。运行中的 FLEX 作业在预约到期或删除后仍保留原名称，可以继续通过该过滤条件查询。
手动删除或到期清理预约时，待调度作业会解除预约绑定并以 `ReservationDeleted` 为原因进入 hold，因此不再匹配原预约名称。
查询作业步时按所属作业筛选。不支持与 `--count` 同时使用。
例如 `cqueue -R course -o "%j %t %v"` 显示作业 ID、状态和预约名称。
Slurm 适配同时支持 `squeue -R course`
和 `squeue --reservation=course,lab -o "%i %T %v"`。

**-h, --help**

:   **适用于：** `作业`, `作业步`  
显示cqueue命令的帮助信息。

**-v, --version**

:   **适用于：** `作业`, `作业步`  
显示cqueue版本信息。

**-C, --config=&lt;path&gt;**

:   **适用于：** `作业`, `作业步`  
配置文件路径。默认值："/etc/crane/config.yaml"。

**--deadline**

:   在默认作业输出中增加截止时间列，无需传入参数值。时间使用本地时区，未设置时显示 `unknown`。也可用 `--format "%j %deadline"` 指定该字段。

**-F, --full**

:   **适用于：** `作业`, `作业步`  
显示完整的内容而不截断。默认情况下，每项输出30个字符。

**-N, --noheader**

:   **适用于：** `作业`, `作业步`  
输出时隐藏表头。

**-m, --max-lines=&lt;number&gt;**

:   **适用于：** `作业`, `作业步`  
指定输出结果的最大条数。例如，`-m=500`将输出限制为500行。默认显示100条。

**-i, --iterate=&lt;seconds&gt;**

:   **适用于：** `作业`, `作业步`  
指定间隔秒数刷新查询结果。例如，`-i=3`表示每隔3秒输出一次查询结果。

**--json**

:   **适用于：** `作业`, `作业步`  
以JSON格式输出命令执行结果，而不是表格格式。

**-s, --step[=&lt;stepid1,stepid2,...&gt;]**

:   **适用于：** `作业步`    
查询作业步信息而非作业信息。接受可选的逗号分隔的作业步ID列表：普通作业格式为 `jobid.stepid`，已物化数组子任务格式为
`jobid_arraytaskid.stepid`（如 `123.1,123.2,456.3,229_0.1`）。如果不提供参数，则显示所有作业步。此选项将查询模式从作业切换到作业步，且不会返回 pending 数组父容器。

**-j, --job=&lt;jobid1,jobid2,...&gt;**

:   **适用于：** `作业`, `作业步`  
指定查询的作业ID（逗号分隔列表）。支持父任务 `jobid` 或已物化子任务 `jobid_arraytaskid`（例如
`-j=229,229_0`）。只指定数组父任务时，会返回同一条 pending 父容器记录和已物化子任务；精确任务选择器在子任务物化后返回真实子任务，尚未物化时则用于定位同一个父容器，因此返回父容器的完整剩余范围，其中可能包含选择器未指定的任务索引。输出中的 `jobid_[range]` 仅是展示格式，不能作为输入选择器。与`--step`一起使用时，过滤属于指定作业（或数组子任务）的作业步。

**-n, --name=&lt;name1,name2,...&gt;**

:   **适用于：** `作业`, `作业步`  
指定查询的作业名（逗号分隔列表，用于多个名称）。

**-t, --state=&lt;state&gt;**

:   **适用于：** `作业`, `作业步`  
指定查询的状态。有效值为'pending(p)'、'running(r)'和'all'。默认为'all'
（显示所有pending和running）。对于作业步，有效状态包括'running'和其他作业步特定状态。

**-S, --start**

:   **适用于：** `作业`  
显示开始时间。对于pending作业，显示预期开始时间。对于running作业，显示实际开始时间。

**-u, --user=&lt;username1,username2,...&gt;**

:   **适用于：** `作业`, `作业步`  
指定查询的用户（逗号分隔列表，用于多个用户）。按指定的用户名过滤作业或作业步。

**-A, --account=&lt;account1,account2,...&gt;**

:   **适用于：** `作业`, `作业步`  
指定查询的账户（逗号分隔列表，用于多个账户）。按指定的账户过滤作业或作业步。

**-p, --partition=&lt;partition1,partition2,...&gt;**

:   **适用于：** `作业`, `作业步`  
指定查询的分区（逗号分隔列表，用于多个分区）。按指定的分区过滤作业或作业步。

**-q, --qos=&lt;qos1,qos2,...&gt;**

:   **适用于：** `作业`, `作业步`  
指定查询的QoS（逗号分隔列表，用于多个QoS）。按指定的服务质量级别过滤作业或作业步。

**--self**

:   **适用于：** `作业`, `作业步`  
仅查看当前用户提交的作业或作业步。

**-o, --format=&lt;format_string&gt;**

:   **适用于：** `作业`, `作业步`  
使用格式说明符自定义输出格式。字段由百分号(%)后跟字符标识。格式规范语法：`%[.]<size><type>`。不带大小：字段使用自然宽度。仅带大小（
`%5j`）：最小宽度，左对齐。带点和大小（`%.5j`）：最小宽度，右对齐。作业查询和作业步查询可用的格式说明符不同（见下面的格式说明符部分）。

## 默认输出字段

查询作业时（默认模式），显示以下字段：

- **JobId**：队列中的逻辑标识。已物化数组子任务显示为 `jobid_arraytaskid`；父容器将剩余未物化范围显示为 `jobid_[range]`，状态为 `Pending`（Slurm 输出模式下为 `PD`）。
- **Partition**：作业运行的分区
- **Name**：作业名
- **User**：作业所有者的用户名
- **Account**：作业计费的账户
- **Status**：当前作业状态（如RUNNING、PENDING）
- **Type**：作业类型（如BATCH、INTERACTIVE）
- **TimeLimit**：作业的时间限制
- **Nodes**：分配的节点数
- **NodeList**：作业运行的节点名称

对于父任务 ID 为 `P` 的数组，cqueue 将已物化子任务显示为 `P_i`，并把父容器中的尚未物化连续范围显示为 `P_[start-end:stride%maxConcurrent]`（没有可选项时省略相应部分）。父行的 `array_spec` 在查询时携带当前剩余范围，不创建虚拟子任务行或新的 raw JobId。全部任务物化后，队列输出隐藏父任务聚合行，只显示子任务。JSON 保留 raw `job_id` 和 `array_task` 字段；逻辑 ID 只在文本表格中格式化。

查询作业步时（使用`--step`），显示以下字段：

- **StepId**：作业步标识，已物化数组子任务格式为 `jobid_arraytaskid.stepid`，普通作业为 `jobid.stepid`
- **JobId**：作业步对应的逻辑作业标识（数组子任务显示为 `jobid_arraytaskid`）
- **Name**：作业步名称
- **Partition**：分区（从父作业继承）
- **User**：用户名（从父作业继承）
- **State**：当前作业步状态
- **ElapsedTime**：作业步启动以来的经过时间
- **NodeList**：作业步运行的节点名称

## 作业格式说明符

查询作业时（默认模式），支持以下格式标识符（不区分大小写）：

| 标识符 | 全名              | 描述                    |
|-----|-----------------|-----------------------|
| %a  | Account         | 与作业关联的账户              |
| %c  | AllocCpus       | 分配给作业的CPU             |
| %C | ReqCpus | 每任务请求的 CPU 数；任务数缺失时为 `unknown` |
| %deadline | Deadline | 作业的绝对截止时间，未设置时为 `unknown` |
| %e  | ElapsedTime     | 作业启动以来的经过时间           |
| %h  | Held            | 作业的保持状态               |
| %j  | JobID           | 队列逻辑ID（已物化子任务为 `jobid_arraytaskid`，pending 父容器为 `jobid_[range]`） |
| %k  | Comment         | 作业的备注                 |
| %l  | TimeLimit       | 作业的时间限制               |
| %L  | NodeList        | 作业运行的节点列表（或pending原因） |
| %m  | AllocMemPerNode | 每个节点分配的内存             |
| %M  | ReqMemPerNode   | 每个节点请求的内存             |
| %n  | Name            | 作业名                   |
| %N  | NodeNum         | 作业请求的节点数              |
| %o  | Command         | 作业的命令行                |
| %p  | Priority        | 作业的优先级                |
| %P  | Partition       | 作业运行的分区               |
| %q  | QoS             | 作业的服务质量级别             |
| %Q  | ReqCpuPerNode   | 每个节点请求的CPU数           |
| %r  | ReqNodes        | 请求的节点                 |
| %R  | Reason          | pending状态的原因          |
| %s  | SubmitTime      | 作业的提交时间               |
| %S  | StartTime       | 作业的开始时间               |
| %t  | State           | 作业的当前状态               |
| %T  | JobType         | 作业类型                  |
| %u  | User            | 提交作业的用户               |
| %U  | Uid             | 作业的UID                |
| %v  | Reservation     | 作业关联的预约名称              |
| %x  | ExcludeNodes    | 从作业中排除的节点             |
| %X  | Exclusive       | 作业的独占状态               |

## 作业步格式说明符

查询作业步时（使用`--step`），支持以下格式标识符（不区分大小写）：

| 标识符 | 全名          | 描述                    |
|-----|-------------|-----------------------|
| %i  | StepId      | 作业步ID，已物化数组子任务格式为 `jobid_arraytaskid.stepid` |
| %j  | JobId       | 作业步对应的逻辑作业ID（数组子任务为 `jobid_arraytaskid`） |
| %n  | Name        | 作业步名称                 |
| %P  | Partition   | 分区（从父作业继承）            |
| %u  | User        | 用户名（从父作业继承）           |
| %U  | Uid         | 用户ID                  |
| %e  | ElapsedTime | 作业步启动以来的经过时间          |
| %L  | NodeList    | 作业步运行的节点列表            |
| %t  | State       | 作业步的当前状态              |
| %l  | TimeLimit   | 作业步的时间限制              |
| %N  | NodeNum     | 分配给作业步的节点数            |
| %a  | Account     | 账户（从父作业继承）            |
| %q  | QoS         | 服务质量（从父作业继承）          |
| %o  | Command     | 作业步的命令行               |

## 使用示例

### 基本作业查询

**查看所有作业：**

```bash
cqueue
```

```text
[cranetest@crane01 ~]$ cqueue
JOBID  PARTITION  NAME      USER       ACCOUNT    STATUS   TYPE   TIME      TIMELIMIT  NODES  NODELIST/REASON
30685  CPU        Test_Job  cranetest  CraneTest  Pending  Batch  -         00:30:01   2      Priority
30686  CPU        Test_Job  cranetest  CraneTest  Pending  Batch  -         00:30:01   2      Priority
30687  CPU        Test_Job  cranetest  CraneTest  Pending  Batch  -         00:30:01   2      Priority
30683  CPU        Test_Job  cranetest  CraneTest  Running  Batch  00:01:33   00:30:01   2      crane[02-03]
30684  CPU        Test_Job  cranetest  CraneTest  Running  Batch  00:01:31   00:30:01   2      crane[02-03]
```

**显示帮助：**

```bash
cqueue -h
```

```text
[cranetest@crane01 ~]$ cqueue -h
Display the job information and queue status

Usage:
  cqueue [flags]

Flags:
  -A, --account string        Specify accounts to view (comma separated list), 
                              default is all accounts
  -C, --config string         Path to configuration file (default "/etc/crane/config.yaml")
  -o, --format string         Specify the output format.
                                Fields are identified by a percent sign (%) followed by a character or string.
                                Format specification: %[[.]size]type
                                  - Without size: field uses natural width
                                  - With size only (%5j): field uses minimum width, left-aligned (padding on right)
                                  - With dot and size (%.5j): field uses minimum width, right-aligned (padding on left)
                              
                              Supported format identifiers or string, string case insensitive:
                                %a/%Account            - Display the account associated with the job/step.
                                %C/%ReqCpus            - Display the cpus requested to the job. (For jobs only)
                                %c/%AllocCpus          - Display the cpus allocated to the job. (For jobs only)
                                %e/%ElapsedTime        - Display the elapsed time from the start of the job/step.
                                %h/%Held               - Display the hold state of the job. (For jobs only)
                                %i/%StepId             - Display the ID of the step (format: jobId.stepId). (For steps only)
                                                               Materialized array steps use jobId_arrayTaskId.stepId.
                                %j/%JobID              - Display the logical job ID for the job/step.
                                                               Materialized array tasks use jobId_arrayTaskId; active array parents use jobId_[range%maxConcurrent] when limited.
                                %k/%Comment            - Display the comment of the job. (For jobs only)
                                %K/%Wckey              - Display the wckey of the job.
                                %L/%NodeList           - Display the list of nodes the job/step is running on.
                                %l/%TimeLimit          - Display the time limit for the job/step.
                                %M/%ReqMemPerNode      - Display the requested mem per node of the job. (For jobs only)
                                %m/%AllocMemPerNode    - Display the requested mem per node of the job. (For jobs only)
                                %N/%NodeNum            - Display the number of nodes requested by the job/step.
                                %n/%Name               - Display the name of the job/step.
                                %o/%Command            - Display the command line of the job/step.
                                %P/%Partition          - Display the partition the job/step is running in.
                                %p/%Priority           - Display the priority of the job. (For jobs only)
                                %Q/%ReqCpuPerNode      - Display the requested cpu per node of the job. (For jobs only)
                                %q/%QoS                - Display the Quality of Service level for the job/step.
                                %R/%Reason             - Display the reason of pending. (For jobs only)
                                %r/%ReqNodes           - Display the reqnodes of the job. (For jobs only)
                                %S/%StartTime          - Display the start time of the job. (For jobs only)
                                %s/%SubmitTime         - Display the submission time of the job. (For jobs only)
                                %t/%State              - Display the current state of the job/step.
                                %T/%JobType            - Display the job type. (For jobs only)
                                %U/%Uid                - Display the uid of the job/step.
                                %u/%User               - Display the user who submitted the job/step.
                                %X/%Exclusive          - Display the exclusive status of the job. (For jobs only)
                                %x/%ExcludeNodes       - Display the exclude nodes of the job. (For jobs only)
                              
                              Examples:
                                --format "%j %n %t"              # Natural width for all fields
                                --format "%5j %20n %t"           # Left-aligned: JobID (min 5), Name (min 20), State
                                --format "%.5j %.20n %t"         # Right-aligned: JobID (min 5), Name (min 20), State
                                --format "ID:%8j | Name:%.15n"   # Mixed: left-aligned JobID, right-aligned Name with prefix
                              
                              Note: If the format is invalid or unrecognized, the program will terminate with an error message.
                              
  -F, --full                  Display full information (If not set, only display 30 characters per cell)
  -h, --help                  help for cqueue
  -i, --iterate uint          Display at specified intervals (seconds), default is 0 (no iteration)
  -j, --job string            Specify job ids to view (comma separated list), default is all. Supports jobid or jobid_arraytaskid; active array parents are displayed as jobid_[range%maxConcurrent] when limited
      --json                  Output in JSON format
  -L, --licenses string       Specify licenses to view (comma separated list), default is all licenses
  -m, --max-lines uint32      Limit the number of lines in the output, 0 means no limit (default 10000)
  -n, --name string           Specify job names to view (comma separated list), default is all
  -w, --nodelist string       Specify node names to view (comma separated list or patterns like node[1-10]), default is all
  -N, --noheader              Do not print header line in the output
  -p, --partition string      Specify partitions to view (comma separated list), 
                              default is all partitions
  -q, --qos string            Specify QoS of jobs to view (comma separated list), 
                              default is all QoS
      --self                  Display only the jobs submitted by current user
  -S, --start                 Display expected start time of pending jobs
  -t, --state string          Specify job states to view. Valid value are 'pending(p)', 'running(r)' and 'all'.
                              By default, 'all' is specified and all pending and running jobs will be reported (default "all")
  -s, --step string[="ALL"]   Specify step ids to view (comma separated list), default is all
      --type string           Specify task types to view (comma separated list), 
                              valid values are 'Interactive', 'Batch', 'Container', default is all types
  -u, --user string           Specify users to view (comma separated list), default is all users
  -v, --version               version for cqueue
  ```

**隐藏表头：**

```bash
cqueue -N
```

```text
[cranetest@crane01 ~]$ cqueue -N
30685 CPU Test_Job cranetest CraneTest Pending Batch -         00:30:01 2 Priority
30686 CPU Test_Job cranetest CraneTest Pending Batch -         00:30:01 2 Priority
30687 CPU Test_Job cranetest CraneTest Pending Batch -         00:30:01 2 Priority
30683 CPU Test_Job cranetest CraneTest Running Batch 00:03:33 00:30:01 2 crane[02-03]
30684 CPU Test_Job cranetest CraneTest Running Batch 00:03:31 00:30:01 2 crane[02-03]
```

**显示开始时间：**

```bash
cqueue -S
```

```text
[cranetest@crane01 ~]$ cqueue -S
JOBID PARTITION NAME     USER       ACCOUNT    STATUS   TYPE   TIME      TIMELIMIT NODES NODELIST/REASON
30685 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30686 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30687 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30683 CPU       Test_Job cranetest CraneTest  Running  Batch  00:03:38   00:30:01   2     crane[02-03]
30684 CPU       Test_Job cranetest CraneTest  Running  Batch  00:03:36   00:30:01   2     crane[02-03]
```

### 过滤作业

**查询特定作业：**

```bash
cqueue -j 30686,30687
```

```text
[cranetest@crane01 ~]$ cqueue -j 30686,30687
JOBID PARTITION NAME     USER       ACCOUNT    STATUS  TYPE  TIME TIMELIMIT NODES NODELIST/REASON
30686 CPU       Test_Job cranetest CraneTest  Pending Batch -    00:30:01   2     Priority
30687 CPU       Test_Job cranetest CraneTest  Pending Batch -    00:30:01   2     Priority
```

**按状态过滤（pending作业）：**

```bash
cqueue -t Pending
```

```text
[cranetest@crane01 ~]$ cqueue -t Pending
JOBID PARTITION NAME     USER       ACCOUNT    STATUS  TYPE  TIME TIMELIMIT NODES NODELIST/REASON
30685 CPU       Test_Job cranetest CraneTest  Pending Batch -    00:30:01   2     Priority
30686 CPU       Test_Job cranetest CraneTest  Pending Batch -    00:30:01   2     Priority
30687 CPU       Test_Job cranetest CraneTest  Pending Batch -    00:30:01   2     Priority
```

**按状态过滤（running作业，简写）：**

```bash
cqueue -t r
```

```text
[zhouhao@cranetest01 ~]$ cqueue -t r
JOBID PARTITION NAME        USER     ACCOUNT         STATUS   TYPE   TIME      TIMELIMIT NODES NODELIST/REASON
246   CPU       Test_Job_003 zhouhao  subAccountTest  Running  Batch  00:01:49   00:03:01   1     cranetest03
```

**查询特定用户的作业：**

```bash
cqueue -u cranetest
```
```text
[cranetest@crane01 ~]$ cqueue -u cranetest
JOBID PARTITION NAME     USER       ACCOUNT    STATUS   TYPE   TIME      TIMELIMIT NODES NODELIST/REASON
30685 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30686 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30687 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30683 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:11   00:30:01   2     crane[02-03]
30684 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:09   00:30:01   2     crane[02-03]
```

**仅显示当前用户的作业：**

```bash
cqueue --self
```

```text
[zhouhao@cranetest01 ~]$ cqueue --self
JOBID PARTITION NAME        USER     ACCOUNT         STATUS   TYPE   TIME      TIMELIMIT NODES NODELIST/REASON
246   CPU       Test_Job_003 zhouhao  subAccountTest  Running  Batch  00:01:12   00:03:01   1     cranetest03
```

**查询特定账户的作业：**

```bash
cqueue -A CraneTest
```

```text
[cranetest@crane01 ~]$ cqueue -A CraneTest
JOBID PARTITION NAME     USER       ACCOUNT    STATUS   TYPE   TIME      TIMELIMIT NODES NODELIST/REASON
30685 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30686 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30687 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30683 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:32   00:30:01   2     crane[02-03]
30684 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:30   00:30:01   2     crane[02-03]
```

**按分区过滤：**

```bash
cqueue -p CPU
```

```text
[cranetest@crane01 ~]$ cqueue -p CPU
JOBID PARTITION NAME     USER       ACCOUNT    STATUS   TYPE   TIME      TIMELIMIT NODES NODELIST/REASON
30685 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30686 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30687 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30683 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:50   00:30:01   2     crane[02-03]
30684 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:48   00:30:01   2     crane[02-03]
```

**按作业名过滤：**

```bash
cqueue -n test
```

```text
[root@cranetest-rocky01 zhouhao]# cqueue -n test
JOBID   PARTITION   NAME   USER   ACCOUNT   STATUS   TYPE   TIME   TIMELIMIT   NODES   NODELIST/REASON
1276686 CPU         test   root   ROOT      Pending  Batch  -      00:03:01    1       Priority
```

**按QoS过滤：**

```bash
cqueue -q test_qos
```

```text
[zhouhao@cranetest01 ~]$ cqueue -q test_qos
JOBID PARTITION NAME        USER     ACCOUNT         STATUS   TYPE   TIME      TIMELIMIT NODES NODELIST/REASON QOS
246   CPU       Test_Job_003 zhouhao  subAccountTest  Running  Batch  00:02:40   00:03:01   1     cranetest03     test_qos
```

### 输出控制

**限制输出到3行：**

```bash
cqueue -m 3
```

```text
[cranetest@crane01 ~]$ cqueue -m 3
JOBID PARTITION NAME     USER       ACCOUNT    STATUS  TYPE  TIME TIMELIMIT NODES NODELIST/REASON
30685 CPU       Test_Job cranetest CraneTest  Pending Batch -    00:30:01   2     Priority
30686 CPU       Test_Job cranetest CraneTest  Pending Batch -    00:30:01   2     Priority
30687 CPU       Test_Job cranetest CraneTest  Pending Batch -    00:30:01   2     Priority
```

**每3秒自动刷新：**

```bash
cqueue -i 3
```

```text
[cranetest@crane01 ~]$ cqueue -i 3
2024-07-24 11:39:02
JOBID PARTITION NAME     USER       ACCOUNT    STATUS   TYPE   TIME      TIMELIMIT NODES NODELIST/REASON
30685 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30686 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30687 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30683 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:36   00:30:01   2     crane[02-03]
30684 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:34   00:30:01   2     crane[02-03]

2024-07-24 11:39:05
JOBID PARTITION NAME     USER       ACCOUNT    STATUS   TYPE   TIME      TIMELIMIT NODES NODELIST/REASON
30685 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30686 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30687 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30683 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:39   00:30:01   2     crane[02-03]
30684 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:37   00:30:01   2     crane[02-03]

2024-07-24 11:39:08
JOBID PARTITION NAME     USER       ACCOUNT    STATUS   TYPE   TIME      TIMELIMIT NODES NODELIST/REASON
30685 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30686 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30687 CPU       Test_Job cranetest CraneTest  Pending  Batch  -         00:30:01   2     Priority
30683 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:42   00:30:01   2     crane[02-03]
30684 CPU       Test_Job cranetest CraneTest  Running  Batch  00:04:40   00:30:01   2     crane[02-03]
```

**JSON输出：**

```bash
cqueue --json
```

### 自定义格式输出

**所有字段使用自然宽度：**

```bash
cqueue --format "%j %n %t"
```

**左对齐，带最小宽度：**

```bash
cqueue --format "%5j %20n %t"
```

**右对齐，带最小宽度：**

```bash
cqueue --format "%.5j %.20n %t"
```

**带标签的混合格式：**

```bash
cqueue --format "ID:%8j | Name:%.15n | State:%t"
```

**复杂自定义格式：**

```bash
cqueue -o="%n %u %.5j %.5t %.3T %.5T"
```
```text
[cranetest@crane01 ~]$ cqueue -o="%n %u %.5j %.5t %.3T %.5T"
NAME     USER       JOBID  STATU TYP TYPE
Test_Job cranetest  30685  Pendi Bat Batch
Test_Job cranetest  30686  Pendi Bat Batch
Test_Job cranetest  30687  Pendi Bat Batch
Test_Job cranetest  30683  Runni Bat Batch
Test_Job cranetest  30684  Runni Bat Batch
```

### 作业步查询

**查询所有作业步：**

```bash
cqueue --step
```

**查询特定作业步：**

```bash
cqueue --step 100.1,100.2,200.3
```

**查询特定作业的作业步：**

```bash
cqueue --step -j 123
```

**使用自定义格式查询作业步：**

```bash
cqueue --step --format "%i %n %t %e %L"
```

!!! note "查询容器作业"
    容器作业（Pod）和容器步骤的类型显示为 `Container`。使用 `cacct --type Container` 可过滤容器作业，或使用 `cqueue --step -j <pod_job_id>` 查看容器作业的步骤。更多容器操作参见 [ccon 命令手册](ccon.md)。

**查询特定用户的作业步：**

```bash
cqueue --step -u username
```

**作业步右对齐格式：**

```bash
cqueue --step --format "%.10i %.20n %.10t"
```

**按状态过滤作业步：**

```bash
cqueue --step -t running
```

**查询多个作业的作业步：**

```bash
cqueue --step -j 100,200,300
```

## 相关命令

- [cbatch](cbatch.md) - 提交批处理作业
- [crun](crun.md) - 运行交互式作业和作业步
- [calloc](calloc.md) - 分配资源供交互式使用
- [ccancel](ccancel.md) - 取消作业和作业步
- [cacct](cacct.md) - 查询已完成的作业
- [ccontrol](ccontrol.md) - 控制和查询作业/作业步
- [ccon](ccon.md) - 容器作业管理
- [creport](creport.md) - 查询作业相关统计信息
