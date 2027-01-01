# Cluster Configuration

This guide explains how to configure CraneSched through the `/etc/crane/config.yaml` file to set up your cluster topology, partitions, and scheduling policies.

!!! info
    The configuration file must be **identical on all nodes** (control and compute nodes). Any changes require restarting the affected services.

## Quick Start Example

A minimal configuration for a 4-node cluster:

```yaml
# Cluster identification
ControlMachine: crane01
ControlMachineAddr: 10.0.0.1
ClusterName: my_cluster

# Database configuration
DbConfigPath: /etc/crane/database.yaml

# Node definitions
Nodes:
  - name: "crane[01-04]"
    cpu: 4
    memory: 8G

# Partition definitions
Partitions:
  - name: compute
    nodes: "crane[01-04]"
    priority: 5

DefaultPartition: compute
```

## Prerequisite: Crane System User

**Control node only**: The `crane` user is required when starting with systemd (automatic with packages):

```bash
sudo groupadd --system crane 2>/dev/null || true
sudo useradd --system --gid crane --shell /usr/sbin/nologin --create-home crane 2>/dev/null || true
```

!!! note
    - Compute nodes run craned as root, no crane user needed
    - Running binaries directly uses the current user, no crane user needed
    - When using centralized user management, ensure the `crane` user has write access to the `CraneBaseDir` directory

## Essential Configuration

### Cluster Settings

Define basic cluster information:

```yaml
# Hostname of the node running cranectld (control node)
ControlMachine: crane01

# Optional address used to connect to cranectld. Defaults to ControlMachine.
ControlMachineAddr: 10.0.0.1

# Name of this cluster
ClusterName: my_cluster

# Path to database configuration file
DbConfigPath: /etc/crane/database.yaml

# Base directory for CraneSched data and logs
CraneBaseDir: /var/crane/
```

- **ControlMachine**: Hostname of your control node, used as the control node identity and TLS target name
- **ControlMachineAddr**: Optional address used for connecting to the control node. Defaults to `ControlMachine`
- **ClusterName**: Used for identification in multi-cluster environments
- **CraneBaseDir**: All relative paths are based on this directory

### Slurm-Compatible Environment

```yaml
# Enabled by default. Set to false to disable compatibility variables.
EnableSlurmCompatibleEnv: true
```

When enabled, jobs and steps generate `SLURM_*` compatibility variables in addition to `CRANE_*` variables for existing scripts and MPI launchers. Restart the affected services after changing the configuration. See [Job Environment Variables](../../reference/job_env_vars.md) for job versus step scope, node-list formats, and task IDs. This switch does not install command entry points such as `srun` or enable every Slurm command option.

### Node Definitions

Specify compute node resources:

```yaml
Nodes:
  # Node range notation
  - name: "crane[01-04]"
    NodeHostname: "crane[01-04].example.com"
    NodeAddr: "10.0.0.[1-4]"
    cpu: 4
    memory: 8G

  # Individual nodes
  - name: "crane05"
    cpu: 8
    memory: 16G

  # Nodes with GPUs
  - name: "crane[06-07]"
    cpu: 8
    memory: 32G
    gres:
      - name: gpu
        type: a100
        DeviceFileRegex: /dev/nvidia[0-3]

  # FUTURE placeholder nodes (dynamic nodes)
  - name: "future[01-02]"
    cpu: 8
    memory: 32G
    state: FUTURE
    features: [gpu, highmem]
```

**Node Parameters:**

- **name**: CraneSched node name or range (e.g., `node[01-10]`). This is the node identifier shown to users and used in partitions.
- **NodeHostname**: Optional OS hostname or range for matching the local `craned` host. Defaults to `name`.
- **NodeAddr**: Optional address or range used by `cranectld` to connect to `craned`. Defaults to `NodeHostname`.
- **cpu**: Number of CPU cores, up to 65536
- **memory**: Total memory, up to 10T (supports K, M, G, T suffixes)
- **sockets**: Positive number of CPU sockets, defaults to `1`; must evenly divide `cpu`. Invalid CPU, memory or socket values cause startup to fail for both static and FUTURE nodes.
- **gres**: Generic resources like GPUs (optional)
- **state**: Optional. Only `FUTURE` is supported for now. A FUTURE node is a placeholder with no real machine bound at startup: a machine started with `craned -F [feature]` is mapped to an unmapped FUTURE node whose hardware spec is satisfied by the local hardware (detected CPU count and memory no less than configured, carrying the given feature if specified). FUTURE nodes must belong to a partition and should not configure `NodeHostname`/`NodeAddr` (they are overridden with the real machine's address at mapping time). An unmapped FUTURE node takes part in neither scheduling nor partition resources. Its defined resources still count towards the capacity limit checked at job submission, so jobs that depend on them stay pending until the node is mapped.
- **features**: Optional list of node tags, currently used to filter FUTURE node mapping for `craned -F <feature>`

FUTURE mapping supports both `TLS.Enabled=true` and `TLS.Enabled=false`; use the same setting on the controller and compute nodes. During the initial reverse connection request, `cranectld` learns the machine's `gethostname()` value and connection address. Registration, heartbeat and state updates verify the mapped address and current session in both modes. No machine hostname allowlist or controller restart is required. `TLS.AllowedNodes` controls frontend certificate signing and is independent of FUTURE mapping.

When TLS is enabled, `cranectld` also verifies the authenticated client certificate. Short hostnames are qualified with `TLS.DomainSuffix` for certificate verification and reverse TLS connections; for example, `worker01` with suffix `crane.local` uses `worker01.crane.local`. Full hostnames are used as reported. FUTURE nodes use the existing shared internal certificate setup: deploy the same certificate and private key through `TLS.InternalCertFilePath` and `TLS.InternalKeyFilePath` on the controller and compute nodes. The certificate's DNS SANs (or CN when DNS SANs are absent) must cover the machine's TLS hostname; a shared wildcard certificate such as `*.crane.local` can cover multiple machines. User certificates cannot claim nodes.

Scheduling uses the FUTURE definition's resources; detected host resources only establish that the machine has enough capacity. Definitions in `config.yaml` are loaded when ctld starts. Add nodes at runtime with `ccontrol create node` and specify their resources there; definitions, FUTURE mappings, and node runtime states (drain state, reason, outage, power state, and registration status) are persisted in the `.nodes` state file without changing configuration or restarting ctld. The file does not exist while there is nothing to record; an existing empty file is treated as damaged and ctld refuses to start. Rolling back to an older `cranectld` release that does not support `runtime_states`-only `.nodes` files requires restoring the pre-upgrade backup (or removing `.nodes` when no dynamic or mapped FUTURE nodes exist). A node created at runtime may be moved into `config.yaml` with the same definition; after a restart it is managed as a configured node and keeps its binding.

FUTURE definitions must omit `gres` or use an empty list; non-empty GRES is rejected because dynamic device initialization is not supported. A `craned -F` configuration may omit local `Nodes` and `Partitions`; independent options such as `CranedForeground` and `Container` still apply.

For a bound YAML FUTURE node, its name, FUTURE state, CPU, memory, sockets, features and partition membership must match the persisted definition on controller restart. Feature order/case and partition order may change without changing their meaning. Partition policies (such as ACLs and memory defaults) may be edited independently. `NodeHostname`/`NodeAddr` do not override a persisted binding. To change a protected field, drain the node and wait for all allocations, including completing jobs, to finish; remove its reservations, stop the old Craned, and run `ccontrol update NodeName=<name> State=FUTURE` with the old YAML still loaded. Then edit YAML, restart Ctld and reconnect Craned. Admission checks CPU, memory and the requested feature again. If restart reports a conflict, restore the previous YAML first and follow this procedure; do not delete the `.nodes` file, which is needed for recovery.

Hostname rules:

- `craned` matches the local short hostname and full hostname against `name` and
  `NodeHostname`.
- When TLS is enabled, configure `ControlMachine` and `NodeHostname` as FQDNs
  ending with `TLS.DomainSuffix`.

**Node Range Notation:**

- `crane[01-04]` expands to: crane01, crane02, crane03, crane04
- `cn[1-3,5]` expands to: cn1, cn2, cn3, cn5
- `crane[01-04].example.com` expands to: crane01.example.com, crane02.example.com, crane03.example.com, crane04.example.com

### Partition Configuration

Organize nodes into partitions:

```yaml
Partitions:
  # CPU partition
  - name: CPU
    nodes: "crane[01-04]"
    priority: 5

  # GPU partition  
  - name: GPU
    nodes: "crane[05-08]"
    priority: 3
    DefaultMemPerCpu: 4096  # 4GB per CPU (in MB)
    MaxMemPerCpu: 8192      # 8GB maximum per CPU

# Default partition for job submission
DefaultPartition: CPU
```

**Partition Parameters:**

- **name**: Partition identifier
- **nodes**: Node range belonging to this partition
- **priority**: Higher values = higher priority (affects scheduling)
- **DefaultMemPerCpu**: Default memory per CPU in MB. When both memory defaults are zero or omitted, compute this once from the non-FUTURE YAML nodes of the partition at startup. A partition without non-FUTURE nodes must explicitly configure a positive `DefaultMemPerCpu` or `DefaultMemPerNode`. Node additions/removals do not change this default; jobs, steps and partition queries use the same value.
- **MaxMemPerCpu**: Maximum memory per CPU in MB (0 = no limit)
- **MaxMemPerNode**: Maximum memory per node in MB (0 = no limit)

The two maximums apply when allocating a Job. A Step, including one with an explicit memory request, is limited by the resources allocated to its parent Job.

### Scheduling Policy

Configure job scheduling behavior:

```yaml
# Scheduling algorithm
# Options: priority/basic, priority/multifactor
PriorityType: priority/multifactor

# Favor smaller jobs in scheduling
PriorityFavorSmall: true

# Maximum age for priority calculation (days-hours format)
PriorityMaxAge: 14-0

# Priority factor weights
PriorityWeightAge: 500           # Job wait time weight
PriorityWeightFairShare: 10000   # Fair share weight
PriorityWeightJobSize: 0         # Job size weight (0=disabled)
PriorityWeightPartition: 1000    # Partition priority weight
PriorityWeightQoS: 1000000       # QoS priority weight

CraneCtld:
  JobRequeue: true               # Allow batch jobs to be requeued by default
  MaxRequeueCount: 5             # Hold a job after it reaches this requeue count
```

## Network Settings

### Control Node (cranectld)

```yaml
# Listening address and ports for cranectld
CraneCtldListenAddr: 0.0.0.0
CraneCtldListenPort: 10011
CraneCtldForInternalListenPort: 10013
```

### Compute Nodes (craned)

```yaml
# Listening address and port for craned
CranedListenAddr: 0.0.0.0
CranedListenPort: 10010

# Health check settings
Craned:
  PingInterval: 15        # Ping cranectld every 15 seconds
  CraneCtldTimeout: 5     # Timeout for cranectld connection
  KillWait: 30
  SupervisorCompletionTimeout: 30
  ConstrainDeviceMemory: false
  ConstrainSwapSpace: true
  AllowedSwapSpace: 0
```

<a id="killwait"></a>

`Craned.KillWait` controls the grace period for user cancellation, time limits,
and deadlines of compute-node tasks. It defaults to `30` seconds and accepts
integers from `0` through `65533`. Following Slurm's job/step termination path,
the effective minimum is **5 seconds**, including when configured as `0`.
Ordinary batch and interactive (`crun`) tasks receive `SIGCONT`, then `SIGTERM`;
remaining task processes receive `SIGKILL` after the grace period. Tasks which
exit earlier finish without waiting for the deadline. Repeated cancellation
requests do not restart the grace period or replace the first termination cause.
Cancellation, time-limit and deadline outcomes retain their existing accounting
semantics, even if a signal handler exits successfully. Resource release follows
the existing process-exit and cleanup sequence.

Container tasks pass the same grace period to CRI `StopContainer`; the runtime
performs graceful stop and forced termination. The login-node shell started by
`calloc` retains its existing local cancellation behavior. Normal completion and
frontend-disconnection handling are unchanged. Configure the same value on all
compute nodes; restart Craned to apply it to newly started Supervisors. Existing
Supervisors retain the value received at startup. When a step enters
termination, its Supervisor thaws the step's own user workload cgroup locally
before signalling tasks. Failed termination is retried without restarting the
grace period.

Deploy CraneCtld, Craned, and csupervisor from the same release; mixed versions
are unsupported. Let existing jobs finish before upgrading them together.

`Craned.SupervisorCompletionTimeout` is the time Craned waits for a completing
Supervisor before sending `SIGKILL`. Use a positive integer in seconds (default
`30`). Craned preserves any reported step result and reports failure if the
result is missing. With `RunInJob`, allow enough time for the Job Epilog.
Restart Craned after changing this setting.

`Craned.PidsMaxPerCpu` configures the job-level cgroup `pids.max` limit on a
compute node (non-negative integer, default `1024`). Compute nodes must have the
Linux cgroup `pids` controller enabled alongside the other standard controllers
(`cpu`, `memory`, `io`/`blkio`, `cpuset`). When non-zero, Craned writes
`clamp(ceil(allocated_cpus * PidsMaxPerCpu), 512, 4194304)` to the job cgroup's
`pids.max` (the internal floor of `512` preserves headroom for `csupervisor` and
step processes, and failing to write `pids.max` fails job cgroup setup). Set to
`0` to skip writing `pids.max` and leave it unconstrained (`max`). Restart
Craned after changing this setting; existing running jobs keep the `pids.max`
applied when their job cgroup was created.

`Craned.ConstrainSwapSpace` (boolean, default `true`) controls whether job and
step cgroups constrain swap space via `memory.swap.max` on cgroup v2 or
`memory.memsw.limit_in_bytes` on cgroup v1. When `false`, swap is left
unconstrained. `Craned.AllowedSwapSpace` (number in `0`–`100`, default `0`) sets
the swap allowance as a percentage of the allocated RAM limit when
`ConstrainSwapSpace` is `true` (`0` disallows swap beyond the RAM limit,
matching cgroup v1 `memory.memsw.limit_in_bytes == memory.limit_in_bytes`).
Restart Craned after changing either setting. The updated policy applies only
to newly created cgroups and newly started supervisors; existing running jobs
retain their previous swap limits until they finish.

`Craned.ConstrainDeviceMemory` (boolean, default `false`) controls device-memory
enforcement for explicit GPU shard sharing. When `false`, Craned performs
scheduling-only sharing and whole-GPU/shard mutual exclusion without writing
`dmem.max`/`dmem.min` quotas. When `true`, Craned enforces both the device ACL
and exact byte quotas in `dmem.max`/`dmem.min` before releasing a workload to
launch; this requires cgroup v2, the dmem controller, and eBPF support. Missing
explicit mappings, unavailable dmem capability, policy mismatch, or incomplete
cleanup fail closed instead of publishing runnable inventory. Restart Craned
after changing this setting; running allocations are checked read-only and a
configuration change makes recovery fail and quarantines the node.

## Advanced Options

### TLS Encryption

Enable encrypted communication between nodes:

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

### Gres Configuration

> Device resource related configuration

Define generic resources like GPUs, NPUs, and other accelerators:

```yaml
Nodes:
  - name: "gpu[01-02]"
    cpu: 16
    memory: 64G
    gres:
      - name: gpu
        type: a100
        # Choose ONE: DeviceFileRegex or DeviceFileList
        # 1) DeviceFileRegex: each expanded entry corresponds to ONE device
        DeviceFileRegex: /dev/nvidia[0-3]
        #
        # 2) DeviceFileList: must be a YAML sequence; each element corresponds
        #    to ONE device, and can expand into multiple device files for that device.
        #    Note: the FIRST expanded path will be used as the device slot id.
        # DeviceFileList:
        #   - /dev/accel0,/dev/accel0_ctl
        #   - /dev/accel1,/dev/accel1_ctl
        #   - /dev/accel2,/dev/accel2_ctl
        #   - /dev/accel3,/dev/accel3_ctl
        #
        # CDI device name configuration (optional, for device injection in containers):
        # Choose ONE: DeviceCDIRegex or DeviceCDIList
        # 1) DeviceCDIRegex: CDI fully qualified names expanded via hostlist syntax.
        # DeviceCDIRegex: nvidia.com/gpu=GPU[0-3]
        #
        # 2) DeviceCDIList: explicit list of CDI fully qualified names, one per device.
        # DeviceCDIList:
        #   - nvidia.com/gpu=GPU0
        #   - nvidia.com/gpu=GPU1
        #   - nvidia.com/gpu=GPU2
        #   - nvidia.com/gpu=GPU3
        #
        # Environment injector for runtime
        EnvInjector: nvidia
```

**Gres Parameters:**

- **name**: Generally the resource type such as: `GPU`, `NPU`, etc.
- **type**: Generally the resource model such as: `A100`, `3090`, etc.
- **DeviceFileRegex**: The device files under the /dev directory corresponding to the resource, suitable for resources where one physical device corresponds to one device file, **each file corresponds to one Gres resource in the system**, supports Regex format. Common device corresponding device files. Such as Nvidia, AMD, Hygon DCU, Ascend, etc.
- **DeviceFileList**: Suitable for **Gres resources where one physical device corresponds to multiple device files under /dev**.
  - Type: must be a YAML sequence (list).
  - Semantics: each element corresponds to ONE Gres device; the element can expand to multiple device file paths for that device.
  - Note: the system uses the FIRST expanded path as the device slot id; put the primary device node (e.g. `/dev/nvidiaX`) first.

Choose one between DeviceFileRegex and DeviceFileList. The device files must exist, **otherwise Craned will report an error and exit during startup**.

- **DeviceCDIRegex**: Used for [CDI (Container Device Interface)](https://github.com/cncf-tags/container-device-interface) device injection in container scenarios. Expands CDI Fully Qualified Device Names via hostlist syntax, in the format `vendor/class=device`, e.g., `nvidia.com/gpu=GPU[0-3]`. The number of expanded names **must** equal the number of devices expanded from DeviceFileRegex / DeviceFileList.
- **DeviceCDIList**: Explicitly list the CDI Fully Qualified Device Name for each device, one list item per device.

Choose one between DeviceCDIRegex and DeviceCDIList. Within the same name:type, **all devices must either all have CDI configured or none at all** — partial configuration is not allowed. Craned will report an error and exit during startup if this constraint is violated. The number of CDI names must match the number of device files one-to-one.

!!! note "When is CDI configuration needed?"
    CDI configuration is only required when running jobs with the container feature (`ccon`) and needing to access devices inside the container. Non-container jobs (`cbatch`, `crun`) do not need CDI configuration as they access device files directly via cgroups. If the cluster does not use the container feature, or the device vendor already injects devices via runtime hooks (e.g., NVIDIA Container Toolkit), CDI configuration is also not needed.

- **EnvInjector**: Environment variables that the device needs to inject

    - Optional values: corresponding environment variables
    
    - `nvidia`: `CUDA_VISIBLE_DEVICES`
    - `hip`: `HIP_VISIBLE_DEVICES`
    - `ascend`: `ASCEND_RT_VISIBLE_DEVICES`

- Common vendor device file paths and related configurations

| Vendor | Device File Path | EnvInjector |
| :---------- | :---------------------- | :---------- |
| Nvidia | /dev/nvidia0 ... | nvidia |
| AMD/Hygon DCU | /dev/dri/renderD128... | hip |
| Ascend | /dev/davinci0 ... | ascend |
| Iluvatar | /dev/iluvatar0 ... | nvidia |

#### Explicit GPU Shard Sharing

An NVIDIA node can divide one explicitly configured physical GPU into a fixed
number of shards. The node configuration must contain both a `gpu` entry and a
`shard` entry; only one `shard` mapping with a single device-file binding is
supported:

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
        # Required explicit region from kernel dmem.capacity; off disables sharing
        DmemRegion: gpu/0000:03:00/vidmem
      - name: shard
        type: a100
        DeviceFileList:
          - /dev/nvidia3
        # Total shards for the physical GPU; must be a positive integer
        Count: 16
```

- When `shard` is configured, every `gpu` entry on the node must specify a
  non-empty `DmemRegion` or `off`. `DmemRegion` must match the kernel
  `dmem.capacity` region; PCI addresses and regions are never discovered
  automatically. `off` excludes that GPU from shared scheduling.
- The `shard` `type` must match its physical GPU's `type`, and `Count` is the
  GPU's total shard capacity (positive integer). The byte quota of an allocation
  is `floor(capacity_bytes / Count) * allocated_shards`.
- Shared and whole-GPU allocations are mutually exclusive: a whole-GPU request
  cannot use a GPU while any shard is allocated there, and a shard request
  cannot use a GPU allocated as a whole device. Release restores inventory
  idempotently.
- Jobs request shards with `--gres=shard:a100:4` (or `--gres=shard:4`) and must
  use one node. Shard requests do not support job arrays, reservations, or
  shared container steps; multi-node requests and one `shard` mapping binding
  multiple GPU files are rejected. Ordinary GPU nodes without a `shard` entry
  do not need `DmemRegion` and keep their existing whole-GPU behavior.
- With `EnableSlurmCompatibleEnv`, shared allocations also produce
  `SLURM_SHARDS_ON_NODE` and `SLURM_SHARD_MEM_PER_GPU` (comma-separated
  `PCI=<MiB>M` items, for example `0000:03:00.0=1024M`); inherited old values
  with those names are cleared whether the switch is enabled or disabled. See
  [job environment variables](../../reference/job_env_vars.md).
- When `ConstrainDeviceMemory` is enabled, Craned writes and reads back
  `dmem.max`/`dmem.min` before launching workloads; the Supervisor revalidates
  the cgroup policy, allocation snapshot, and quotas before its own launch.
  Recovery verifies existing limits read-only and never rewrites them. If a
  cgroup ACL, dmem write/readback, snapshot, or cleanup check fails, Craned
  blocks new shared or whole-GPU workload launches, creates
  `CraneBaseDir/shard-launch-blocked` when writable, and requests node drain
  during registration/heartbeats, retrying failed drain requests. The marker
  and controller-held drain reason persist quarantine across restarts even when
  the local marker cannot be written. To reconcile, drain the node, wait for
  affected allocations to finish or clean up, clear the node drain, stop
  Craned before removing the marker if present, and then start Craned again.
  Do not manually delete snapshots under
  `CraneBaseDir/shared-cgroup-snapshots` while allocations are running.

### Queue Limits

Control job queue size and scheduling behavior:

```yaml
# Maximum pending jobs in queue (max: 900000)
PendingQueueMaxSize: 900000

# Jobs to schedule per cycle (max: 200000)
ScheduledBatchSize: 100000

# Reject jobs when queue is full
RejectJobsBeyondCapacity: false
```

### Partition Access Control

Restrict partition access by account:

```yaml
Partitions:
  - name: restricted
    nodes: "special[01-04]"
    priority: 10
    # Only these accounts can use this partition
    AllowedAccounts: project1,project2
    
  - name: public
    nodes: "compute[01-20]"
    priority: 5
    # All accounts except these can use this partition
    DeniedAccounts: banned_account
```

!!! warning
    `AllowedAccounts` and `DeniedAccounts` are mutually exclusive. If `AllowedAccounts` is set, `DeniedAccounts` is ignored.

### Logging and Debugging

Configure log levels and locations:

```yaml
# Log levels: trace, debug, info, warn, error
CraneCtldDebugLevel: info
CranedDebugLevel: info

# Log file paths (relative to CraneBaseDir)
CraneCtldLogFile: cranectld/cranectld.log
CranedLogFile: craned/craned.log

# Run in foreground (useful for debugging)
CraneCtldForeground: false
CranedForeground: false

CraneCtld:
  # Maximum log file size for cranectld
  MaxLogFileSize: 50M
  # Maximum log file number for cranectld
  MaxLogFileNum: 3  

Craned:
  # Maximum log file size for craned
  MaxLogFileSize: 50M
  # Maximum log file number for craned
  MaxLogFileNum: 3  

Supervisor:
  # Maximum log file size for supervisor
  MaxLogFileSize: 50M
  # Maximum log file number for supervisor
  MaxLogFileNum: 3  
            
```


### Supervisor Configuration

Supervisor is CraneSched's job execution management component, responsible for controlling job steps on compute nodes.

```yaml
Supervisor:
  # Path to supervisor executable
  Path: /usr/libexec/csupervisor
  
  # Supervisor log level: trace, debug, info, warn, error
  DebugLevel: trace
  
  # Log directory (relative to CraneBaseDir)
  LogDir: supervisor

  # Worker threads created in each supervisor process
  ThreadPoolSize: 4
```

**Supervisor Parameters:**

- **Path**: Full path to the supervisor executable. The default path is `/usr/libexec/csupervisor`, **which is typically set correctly during installation**.
- **DebugLevel**: Controls the verbosity of supervisor logs. Available values include `trace` (most verbose), `debug`, `info`, `warn`, `error` (least verbose). For production environments, `info` or `warn` is recommended.
- **LogDir**: Dedicated directory for supervisor logs, relative to `CraneBaseDir`. The directory belongs to Craned's runtime user and group with mode `0700`; log files use mode `0600`, including newly rotated files. Ordinary job users cannot read these internal diagnostic logs. Every ancestor directory in this path must be trusted and unwritable by untrusted users. Do not share this directory with job scripts or output files, or configure it as a symbolic link.
- **ThreadPoolSize**: Worker threads created in each Supervisor process. The default is `4`; set it to `0` to use the host's hardware concurrency.

!!! tip
    When troubleshooting job execution problems, you can temporarily set `DebugLevel` to `debug` or `trace` for more detailed log information.

## Container Support

CraneSched supports running jobs in containers through CRI (Container Runtime Interface):

```yaml
Container:
  # Enable container support (experimental)
  Enabled: false

  # Path to container runtime socket
  RuntimeEndpoint: /run/containerd/containerd.sock

  # Path to image service socket (usually same as RuntimeEndpoint)
  ImageEndpoint: /run/containerd/containerd.sock

  # Timeout for unary CRI requests, in seconds
  CriRequestTimeout: 120

  # Timeout for pulling images, in seconds (1-3600)
  ImagePullingTimeout: 600

  # DNS configuration (optional)
  Dns:
    ClusterDomain: "cluster.local"
    Servers:
      - "127.0.0.1"
    Searches: []
    Options: []
```

For more container-related configuration, see the [Container runtime configuration guide](../container.md).

## Craned Health Check Configuration
```yaml
HealthCheck:
  # The absolute path to the health check script to be executed
  Program: /path/to/your/script
  # The interval between two periodic health checks, in seconds
  Interval: 60
  # Precisely controls under which node states the HealthCheckProgram is triggered
  NodeState: ANY
  # Indicates whether to randomly stagger the start time of health checks within the interval, rather than starting all checks simultaneously at each interval
  Cycle: false
```

NodeState options:

- **IDLE**: Only execute the health check when no jobs are assigned to the node. This is the safest and most conservative option, as it completely avoids any performance impact on running applications.
- **ALLOC**: Only execute the health check when the node is fully allocated. This provides broader coverage but may interfere with job performance.
- **MIXED**: Execute the health check when the node is partially allocated.
- **ANY**: Execute the health check regardless of the node's allocation state. This offers the widest monitoring coverage but also poses the highest risk of interfering with jobs.
- **NONDRAINED_IDLE**: Execute the health check only when the node has no jobs assigned and its state is not DRAIN.
- **START_ONLY**: Only execute the health check once when Craned starts.


## Applying Changes

After modifying the configuration:

1. **Distribute to all nodes**:
   ```bash
   # Using pdsh
   pdcp -w crane[01-04] /etc/crane/config.yaml /etc/crane/
   ```

2. **Restart services**:
   ```bash
   # Control node
   systemctl restart cranectld
   
   # Compute nodes
   pdsh -w crane[01-04] systemctl restart craned
   ```

3. **Verify changes**:
   ```bash
   cinfo  # Check node and partition status
   ```

## Troubleshooting

**Nodes not appearing**: Check `ControlMachine` identifies the control node and `ControlMachineAddr` points to a reachable control node address.

**Configuration mismatch warnings**: Ensure `/etc/crane/config.yaml` is identical on all nodes.

**Jobs not scheduling**: Verify partition configuration and node membership.

**Resource limits**: Check that requested resources don't exceed node definitions.
