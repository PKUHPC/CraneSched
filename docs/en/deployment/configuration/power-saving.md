# Power saving simulation

Built-in power saving is disabled by default. To use the simulation, build the
controller and compute node services from the product source directory inside
the matching Dev container.

```bash
cmake --preset ci-debug -DCRANE_POWER_SAVING_SIMULATION=ON
cmake --build --preset ci-debug --parallel 4
```

After deploying the simulation build, add these settings to
`/etc/crane/config.yaml`. Set `Nodes` to configured compute node names or a
hostlist expression, then restart the controller.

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

Time values are in seconds. `SuspendTime` defaults to `-1`, which disables idle
suspension. Both timeouts and the check interval take positive integers. Rates
are cluster-wide node counts per minute and `0` means unlimited. If you use
`plugin.yaml`, set its `Enabled` option to `false`.

An idle node enters the suspending state when its idle period expires and becomes
powered off after the suspend timeout. Batch jobs submitted without an array or
reservation can use powered-off nodes. The scheduler prefers ready nodes, then
resuming nodes, then powered-off nodes. An allocated job stays in
`Configuring` until all its nodes are ready. A resume timeout isolates the node
as DOWN and requeues the job with the same ID.
A node that registers a fresh boot late stays isolated until an administrator
uses `ccontrol update nodeName=<node> state=resume`. Use `cinfo` or
`ccontrol show node` to view the power state.

State and action receipts are stored in `CraneBaseDir/cranectld/power-saving/`.
The simulated adapter writes each receipt under `actions/` in the format
`suspend|resume|resume-failed NODE UNIX_TIME ACTION_ID`. Tests can stop `craned`
after observing the suspend receipt and start it with a newer
`CRANE_SIMULATED_BOOT_TIME` in Unix seconds to simulate a fresh boot. Use a separate
state directory for each independent simulation. This version simulates external
power actions through receipts.
