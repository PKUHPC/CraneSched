# Power saving

Built-in power saving is disabled by default and supports two modes:

- **External program mode (`Enabled: true`)**: asynchronously invokes administrator-configured `SuspendProgram`, `ResumeProgram`, optional `ResumeFailProgram`, and optional `ProbeProgram`.
- **Simulation mode (`Simulation: true`)**: requires building with `-DCRANE_POWER_SAVING_SIMULATION=ON` and records local action receipts instead of executing external power scripts.

Built-in power saving is mutually exclusive with `plugin.yaml`; set `Enabled: false` in `plugin.yaml` when enabling it.

## Configuration

Add the following section to `/etc/crane/config.yaml`, set `Nodes` to configured compute node names or a hostlist expression, and restart `cranectld`:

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

All time values are in seconds. `SuspendTime` defaults to `-1` (idle suspension disabled). Timeouts and `CheckInterval` must be positive integers. Rates are cluster-wide node counts per minute (`0` means unlimited).

- Program paths must be absolute regular executable files without group or world write bits.
- Programs run asynchronously outside scheduler locks with `$1` set to the compressed hostlist (or a single node when `BatchDispatch: false`) and environment variables `CRANE_CONF` and `CRANE_POWER_ACTION` (`suspend`, `resume`, `resume-failed`).
- `ResumeProgram` also receives `CRANE_RESUME_FILE`, pointing to a compact JSON file containing `all_nodes_resume` and a `jobs` array (`job_id`, `partition`, `nodes_alloc`, `nodes_resume`, `reservation`). The temporary file is removed when the program exits.
- Optional `ProbeProgram` runs once asynchronously on controller startup and reads `<node> <on|off|unknown>` lines from stdout to reconcile offline power state drift.
- `BootVerification` defaults to `system_boot_time`; use `craned_start_time` in environments that do not reboot the OS (such as S3 suspend or containerized compute nodes).

## Scheduling and administrative control

- Idle nodes enter `POWERING_OFF` after `SuspendTime` and transition to `POWEREDOFF` once `SuspendTimeout` elapses with `craned` disconnected. If `craned` is still alive at `SuspendTimeout`, the node is isolated as failed rather than marked powered off.
- Plain batch jobs (without array or reservation) can be allocated to resuming or powered-off nodes. The scheduler prefers ready nodes, then resuming nodes, then powered-off nodes. Allocated jobs wait in `Configuring` until all nodes register, and preserve their waiting allocations across controller restarts.
- Administrators can control nodes via `ccontrol update nodeName=<node> state=<drain|resume|off|on|power_down|power_down_asap|power_down_force|power_up>` or incremental `setFlags`/`clearFlags`. `DRAIN` and `POWEROFF_ASAP` are independent control bits: entering suspension clears only power-off intent bits and preserves `DRAIN`.
- Resume timeouts isolate the node as `DOWN` and requeue the job with the same ID. Administrators can recover either an offline failed node (resetting it to `POWEREDOFF`) or a late-booted node (returning it to `IDLE`) with `ccontrol update nodeName=<node> state=resume`.

State and action receipts are stored in `CraneBaseDir/cranectld/power-saving/`. In simulation mode, tests can stop `craned` after observing a suspend receipt under `actions/` and restart it with an increasing `CRANE_SIMULATED_BOOT_TIME` (Unix seconds).
