# Prolog/Epilog 配置指南

为提升作业调度的灵活性和可控性，Crane 支持在作业分配及作业步骤执行的不同阶段，
自动调用用户自定义的 Prolog（前置）和 Epilog（后置）脚本，实现作业环境初始化、资源检查、清理等功能。
脚本机制保障安全、高效、可配置，并能适配批处理和交互式作业的不同需求。

Crane 支持多种 `prolog` 和 `epilog` 程序。建议在脚本中使用绝对命令路径，或显式设置 `PATH`；
可用环境取决于钩子类型。
下表说明了在作业分配时可用的 `prolog` 和 `epilog` 及其运行的时间和位置。

| 参数                           | 位置                | 调用者       | 用户                   | 执行时机    |
|------------------------------|-------------------|-----------|----------------------|--------------|
| Prolog（config.yaml）          | 计算节点              | craned    | CranedUser（通常为 root） | 该节点首次启动作业步骤时 |
| CraneCtldProlog（config.yaml） | 主节点（CraneCtld 所在） | cranectld | CranectldUser        | 作业分配时   |
| Epilog（config.yaml）          | 计算节点              | craned    | CranedUser（通常为 root） | 作业结束时   |
| CraneCtldEpilog（config.yaml） | 主节点（CraneCtld 所在） | cranectld | CranectldUser        | 作业结束时   |

下表说明了在作业步骤分配时可用的 `prolog` 和 `epilog` 及其运行的时间和位置。

| 参数                                      | 位置        | 调用者        | 用户            | 执行时机                    |
|-----------------------------------------|-----------|------------|---------------|-----------------------------|
| CrunProlog（config.yaml 或 crun --prolog） | crun 调用节点 | crun 命令    | 执行 crun 命令的用户 | 作业步骤启动前              |
| TaskProlog（config.yaml）                 | 计算节点      | csupervisor | 执行 crun 命令的用户 | 作业步骤启动前              |
| crun --task-prolog                      | 计算节点      | csupervisor | 执行 crun 命令的用户 | 作业步骤启动前              |
| TaskEpilog（config.yaml）                 | 计算节点      | csupervisor | 执行 crun 命令的用户 | 作业步骤完成时              |
| crun --task-epilog                      | 计算节点      | csupervisor | 执行 crun 命令的用户 | 作业步骤完成时              |
| CrunEpilog（config.yaml 或 crun --epilog） | crun 调用节点 | crun 命令    | 执行 crun 命令的用户 | 作业步骤完成时              |

默认情况下，`Prolog` 脚本只会在某个节点首次收到来自新分配的作业步骤时运行；
它不会在分配刚被授予时立即运行 `Prolog`。
如果某个分配的作业步骤从未在某节点运行，则该节点不会为该分配运行 `Prolog`。
此行为可通过 `PrologFlags` 参数进行更改。
而 `Epilog` 脚本则始终在分配释放时于每个节点上运行。

如果指定了多个 `prolog` 或 `epilog` 脚本（例如 "/etc/crane/prolog.d/*"），
它们将按字母逆序（z-a -> Z-A -> 9-0）运行。

`Prolog` 和 `Epilog` 脚本应尽可能简短，且不应调用 Crane 命令
（如 `cqueue`、`ccontrol`、`cacctmgr` 等）。
长时间运行的脚本会导致作业启动或结束缓慢，影响调度。
脚本中调用 Crane 命令可能导致性能问题，应避免使用。

`CranectldProlog` / `CranectldEpilog` 使用独立的作业元数据环境，见[控制节点 Prolog/Epilog](../../reference/job_env_vars.md#控制节点-prologepilog)。

`TaskProlog` 以与用户任务相同的环境执行。该程序的标准输出会被读取并按如下方式处理：

- `export name=value` ：为用户任务设置环境变量
- `unset name` ：清除用户任务中的环境变量
- `print ...` ：写入任务的标准输出

`TaskProlog` 脚本可以是 `bash` 脚本，以下是一个简单示例：
```bash
#!/bin/bash

# TaskProlog 可用于作业步骤运行前的准备工作，也可用于修改用户环境。主要有两种机制，通过向 stdout 打印命令实现：

# 设置变量供用户使用
echo "export VARIABLE_1=HelloWorld"

# 清除用户的变量
echo "unset MANPATH"

# 也可打印消息
echo "print This message has been printed with TaskProlog"
```
上述功能仅限于 `task prolog` 脚本。

计算节点与任务钩子的附加变量、上下文及作用域见[计算节点与任务钩子](../../reference/job_env_vars.md#计算节点与任务钩子)。

## 故障处理

- 如果 `Prolog` 失败（由 `craned` 执行，即 `PrologFlags` 未启用 `RunInJob`），`craned` 会请求 `cranectld` 将节点置为 `DRAIN`（是否生效取决于控制器连通性与节点当前状态）并将作业设为失败；启用 `RunInJob` 时改由 daemon step 的 `csupervisor` 执行，失败仅使步骤失败，不会请求节点 `DRAIN`。
  如果 `Epilog` 失败（由 `craned` 执行，即 `PrologFlags` 未启用 `RunInJob`，包括脚本明确返回非零退出码、超时、信号终止或启动/监控异常），`craned` 会记录错误日志并向 `cranectld` 请求将节点置为 `DRAIN` 并附上分类原因，不自动重试脚本；实际是否生效及是否更新原因取决于控制器连通性与节点当前状态（例如控制器断连或节点处于 `DOWN` 时请求可能失败，节点已处于 `DRAIN` 时会保留原有原因）。若主 `Epilog` 脚本在未执行超时的前提下已正常以 `0` 退出、仅后代进程在刷新宽限后仍持有输出管道，`craned` 会关闭管道并记录告警，按主脚本 `0` 退出视为成功而不触发节点 `DRAIN`。启用 `RunInJob` 时改由 daemon step 的 `csupervisor` 执行，失败仅记录调试日志与追踪状态，不会请求节点 `DRAIN`。
- 如果 `CraneCtldProlog` 失败（返回非零退出码）， 作业会设为失败。
  如果 `CraneCtldEpilog` 失败（返回非零退出码），仅会记录日志。
- 如果 `task prolog` 失败（返回非零退出码）， 该任务会设为失败。
- 如果 `crun prolog` 失败（返回非零退出码）， 该步骤不会运行，前端直接返回失败。
- 如果 `task epilog` 或 `crun epilog` 失败（返回非零退出码）， 仅会记录日志。

## Prolog 和 Epilog 配置
* PrologTimeout: Prolog 脚本的运行超时时间（秒）。
* EpilogTimeout： Epilog 脚本的运行超时时间（秒）。
* PrologEpilogTimeout: Prolog 和 Epilog 脚本的运行超时时间（秒）。
当同时设置时，此参数会覆盖 PrologTimeout 和 EpilogTimeout。
* PrologFlags：用于控制 Prolog 脚本的执行方式，通过不同的标志实现更灵活的作业生命周期管理。可配置一个或多个标志，多个标志用逗号分隔。

配置示例：
```yaml
JobLifecycleHook:
  Prolog: /path/to/prolog.sh
  PrologTimeout: 60
  # PrologFlags: RunInJob # Contain（兼容标志）、RunInJob、Serial
  Epilog: /path/to/epilog.sh
  EpilogTimeout: 60 
  PrologEpilogTimeout: 120
  CranectldProlog: /path/to/cranectld_prolog.sh
  CranectldEpilog: /path/to/cranectld_epilog.sh
  CrunProlog: /path/to/crun_prolog.sh
  CrunEpilog: /path/to/crun_epilog.sh
  TaskProlog: /path/to/task_prolog.sh
  TaskEpilog: /path/to/task_epilog.sh
```

## Prolog 标志
用于控制 Prolog 行为的标志。默认情况下没有设置任何标志。可以用逗号分隔的列表指定多个标志。目前支持的选项包括：

- **Contain**  
  为配置兼容性保留的标志，单独设置它与不设置标志的行为相同。
  Crane 始终为作业创建 daemon step；配置 PAM 后，SSH 等外部进程可被接管到
  daemon step 的用户进程 cgroup，这些能力不依赖此标志。
  `Contain` 不改变 Prolog/Epilog 的执行时机或执行位置，也不会将 Prolog
  迁移到作业 cgroup。需要由 daemon step 的 supervisor 执行这些脚本时，
  请使用 `RunInJob`。

[//]: # (- **ForceRequeueOnFail**  )

[//]: # (  当批处理作业因 Prolog 失败而无法启动时，即使作业请求不重排队，也会自动将其重新排队。)

- **RunInJob**  
  使 Prolog/Epilog 由 daemon step 的 csupervisor 执行。
  Prolog 的启动与 supervisor 迁移到作业 cgroup 之间没有同步，
  因此不能保证 Prolog 在该 cgroup 中执行。
  设置 RunInJob 标志会隐式地设置 Contain 标志。

- **Serial**  
  默认情况下，Prolog 和 Epilog 脚本会在每个节点上并发运行。
  此标志会强制这些脚本在每个节点上串行运行，但会显著降低每个节点上的作业吞吐量。  
  **注意：** 这与 RunInJob 不兼容。

## 示例
**/etc/crane/prolog.sh** 
需先保证脚本有可执行权限，并确保脚本正确
```bash
#!/bin/bash

LOG_FILE="/var/crane/prolog.log"
JOB_ID=$CRANE_JOB_ID
ACCOUNT=$CRANE_JOB_ACCOUNT
NODE_NAME=$CRANE_JOB_NODELIST
DATE=$(date "+%Y-%m-%d %H:%M:%S")

echo "[$DATE] === Prolog Start ===" >> $LOG_FILE
echo "JOB_ID: $JOB_ID" >> $LOG_FILE
echo "ACCOUNT: $ACCOUNT" >> $LOG_FILE
echo "NODE: $NODE_NAME" >> $LOG_FILE

# 检查节点健康状况（示例）
FREE_MEM_MB=$(free -m | awk 'NR==2 {print $4}')
if (( FREE_MEM_MB < 200 )); then
    echo "Node memory low: ${FREE_MEM_MB}MB → reject job" >> $LOG_FILE
    exit 1  # 非 0 → 阻止作业执行
fi

# 输出结束标识
echo "=== Prolog End ===" >> $LOG_FILE
echo "" >> $LOG_FILE

exit 0
```

**`/etc/crane/config.yaml`配置**
```yaml
JobLifecycleHook:
  Prolog: /etc/crane/prolog.sh
```
