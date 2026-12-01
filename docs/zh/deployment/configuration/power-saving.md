# 节能管理

`cranectld` 默认关闭内置节能。内置节能支持两种运行模式：

- **外部电源程序模式（`Enabled: true`）**：异步调用管理员配置的 `SuspendProgram`、`ResumeProgram`、`ResumeFailProgram`（及可选 `ProbeProgram`）执行真实开关机动作。
- **模拟模式（`Simulation: true`）**：需使用 `-DCRANE_POWER_SAVING_SIMULATION=ON` 编译控制器与计算节点服务，仅在本地状态目录写入动作回执用于无硬件测试。

两种模式均与外置 `plugin.yaml` 互斥，启用内置节能时请将 `plugin.yaml` 中的 `Enabled` 设为 `false`。

## 配置示例

在 `/etc/crane/config.yaml` 中加入以下配置并将 `Nodes` 设为已配置的计算节点列表或主机列表表达式，然后重启控制器：

```yaml
PowerSaving:
  Enabled: true
  Simulation: false
  Nodes: "crane[01-02]"
  SuspendProgram: "/etc/crane/power/suspend.sh"
  ResumeProgram: "/etc/crane/power/resume.sh"
  ResumeFailProgram: "/etc/crane/power/resume_fail.sh"
  ProbeProgram: ""
  SuspendTime: 600
  SuspendTimeout: 30
  ResumeTimeout: 120
  ProgramTimeout: 60
  SuspendRate: 60
  ResumeRate: 300
  CheckInterval: 10
  BatchDispatch: true
  FailFastOnProgramError: false
  BootVerification: "system_boot_time"
```

时间单位为秒。`SuspendTime` 默认 `-1` 表示关闭空闲自动挂起；超时与检查周期取正整数；速率为全局每分钟节点数，`0` 表示不限。

- 电源程序路径必须为绝对路径、普通文件、具备可执行权限且禁止 group/other 写权限。
- 控制器在释放调度锁后异步执行电源程序，`$1` 传入压缩主机列表（`BatchDispatch: false` 时逐节点调用），环境变量注入 `CRANE_CONF` 与 `CRANE_POWER_ACTION`（`suspend`、`resume`、`resume-failed`）。
- 调用 `ResumeProgram` 时额外注入 `CRANE_RESUME_FILE`，指向包含 `all_nodes_resume` 与 `jobs` 数组（`job_id`、`partition`、`nodes_alloc`、`nodes_resume`、`reservation`）的紧凑 JSON 文件，脚本结束后自动清理。
- 可选的 `ProbeProgram` 仅在控制器启动恢复时异步执行一次，按行读取标准输出的 `<node> <on|off|unknown>` 进行状态对账。
- `BootVerification` 默认为 `system_boot_time`；在不重启操作系统的休眠或容器环境中可设为 `craned_start_time`。

## 调度与运维控制

- 节点空闲达到 `SuspendTime` 后进入正在断电；`SuspendTimeout` 到期且 `craned` 已断开时进入已断电，若到期时 `craned` 仍存活则转入故障隔离避免假断电。
- 普通非数组、非预约批处理作业可分配到正在恢复或已断电节点，调度器优先选择已就绪节点，其次正在恢复节点，最后已断电节点。作业在所有节点就绪前停留在 `Configuring`，控制器重启时保留其分配占位。
- 管理员可通过 `ccontrol update nodeName=<节点> state=<drain|resume|off|on|power_down|power_down_asap|power_down_force|power_up>` 或增量 `setFlags`/`clearFlags` 组合控制节点。`DRAIN` 与 `POWEROFF_ASAP` 为独立控制位，进入断电时仅清除电源请求位而保留 `DRAIN`。
- 恢复超时将节点隔离为 `DOWN` 并按原 ID 回队作业；离线故障节点或迟到重启节点均可由管理员通过 `ccontrol update nodeName=<节点> state=resume` 恢复调度（离线节点重置回 `POWEREDOFF`，迟到新启动节点恢复为 `IDLE`）。

控制器将状态和动作回执持久化在 `CraneBaseDir/cranectld/power-saving/`。模拟模式下测试可在观察到 `actions/` 下的挂起回执后停止相应 `craned`，再使用递增的 `CRANE_SIMULATED_BOOT_TIME`（Unix 秒）启动它来模拟节点重新开机。
