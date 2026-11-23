# 节能模拟

`cranectld` 默认关闭内置节能。要启用模拟，在配套 Dev 容器中的产品源码目录构建
控制器和计算节点服务。

```bash
cmake --preset ci-debug -DCRANE_POWER_SAVING_SIMULATION=ON
cmake --build --preset ci-debug --parallel 4
```

部署模拟版本后，在 `/etc/crane/config.yaml` 中加入以下配置。将 `Nodes` 设为现有计算节点的名称
或主机列表表达式，再重启控制器。

```yaml
PowerSaving:
  Simulation: true
  Nodes: "crane[01-02]"
  SuspendTime: 600
  SuspendTimeout: 30
  ResumeTimeout: 60
  SuspendRate: 60
  ResumeRate: 300
  CheckInterval: 10
```

时间单位为秒。`SuspendTime` 默认 `-1`，表示关闭空闲挂起。挂起超时、恢复超时和检查周期取正整数。
速率为全局每分钟节点数，`0` 表示不限。如果使用 `plugin.yaml`，
将其中的 `Enabled` 设为 `false`。

节点空闲达到阈值后进入正在断电，挂起超时后进入已断电。非数组、非预约批处理可分配到已断电节点。
调度器优先使用已就绪节点，其次使用正在恢复的节点，最后使用已断电节点。
作业分配后显示 `Configuring`，全部分配节点注册就绪后才启动。
恢复超时将节点隔离为 DOWN 并让作业以原 ID 回队。迟到的新启动注册仍保持隔离，
管理员可确认后使用 `ccontrol update nodeName=<节点> state=resume` 恢复调度。
使用 `cinfo` 或 `ccontrol show node` 查看电源状态。

控制器将状态和动作回执保存在 `CraneBaseDir/cranectld/power-saving/`。
模拟适配器在该目录的 `actions/` 下为每次动作写一条回执，格式为
`suspend|resume|resume-failed NODE UNIX_TIME ACTION_ID`。
测试可在观察到挂起回执后停止相应的 `craned`，再使用递增的
`CRANE_SIMULATED_BOOT_TIME`（Unix 秒）启动它来模拟节点重新开机。
应为每次独立模拟使用独立的状态目录。此初版用回执模拟外部电源动作。
