# ccontrol - Control Cluster Resources

**ccontrol is a command-line tool for managing and controlling CraneSched cluster resources.**

ccontrol provides SQL-style syntax for managing nodes, partitions, jobs, and reservations in a CraneSched cluster. The tool supports operations such as viewing status, updating configurations, holding/releasing jobs, and creating/deleting reservations.

## Job Query Visibility

Job and step summaries (state, resources, times, and nodes) remain public.
Command lines, environments, working directories, extra attributes, and container
metadata are returned only to authenticated owners or global `Operator/Admin/Root`
roles. Sharing an account or being a coordinator does not grant private-detail
access. Step details require access to both the parent job and the step. Container
image passwords are never returned, including to owners and administrators; the
original execution and persisted values remain unchanged.

Restricted text fields display `<restricted>` or are omitted. JSON retains field
types, using empty values or omitted messages and a `query_visibility` value of
`QUERY_VISIBILITY_PUBLIC` or `QUERY_VISIBILITY_DETAILS`. User/Job ID filters and output formats do not grant access.
The same rules apply to `cacct`, `cqueue`, `ccon`, `ceff`, the monitor plugin's job queries, and the corresponding Slurm wrappers.

Non-TLS connections cannot authenticate a caller UID, so they receive public
summaries even for an owner or root. `ccon logs/inspect/inspectp` and updates that
need the original extra attributes fail explicitly when details are restricted.
Use matching frontend and backend releases; this feature needs no database migration.

`show config` still displays the local public configuration without an administrator
check. Configuration permissions and display of TLS file paths are unchanged.

## Command Structure

```
ccontrol <ACTION> <ENTITY> [OPTIONS]
```

### Actions

- **show** - Display information about entities
- **update** - Modify attributes of entities  
- **hold** - Hold entities (prevent jobs from starting)
- **release** - Release previously held entities
- **create** - Create new entities
- **delete** - Delete existing entities
- **reset** - Reset internal counters or state (advanced operations, administrator only)

### Entities

- **node** - Compute nodes
- **partition** - Node partitions
- **job** - Jobs/tasks
- **step** - Job steps (sub-execution units within jobs)
- **reservation** - Resource reservations
- **lic** - License
- **hostnames** - Expanded hostnames from a hostlist expression

## Global Options

- **-h/--help**: Display help message
- **-v/--version**: Show version information
- **-J/--json**: Format output as JSON
- **-C/--config**: Specify alternative configuration file path (default: "/etc/crane/config.yaml")

## Command Reference

### Show Commands

#### Show Nodes

Display information about compute nodes.

```bash
# Show all nodes
ccontrol show node

# Show specific node
ccontrol show node <nodename>
```

**Example:**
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

#### Show Partitions

Display information about partitions.

`TotalCPU/TotalMem/TotalGres` include configured capacity on DOWN nodes; `AvailCPU/AvailMem/AvailGres` count free resources on live nodes only. When a node goes DOWN, its free resources leave the available totals; releasing job resources while it remains DOWN does not increase those totals. `Alloc*` can still include unreleased job resources on temporarily unavailable nodes, so do not assume `Total = Avail + Alloc`.

```bash
# Show all partitions
ccontrol show partition

# Show specific partition
ccontrol show partition <partition_name>
```

**Example:**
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

#### Show Jobs

Display information about jobs.

`Deadline` shows the job's absolute deadline in the local time zone, or `unknown` when unset. It differs from the duration limit in `TimeLimit`. Array tasks inherit their parent array's deadline.

For historical records, `CpusPerTask=Unknown` or `gres=Unknown` in `ReqRes` means the old record lacks the requested task count or requested GRES. It does not mean zero or no resource request; a known empty GRES request displays `None`. Requests and allocations are displayed separately, and missing requests cannot be inferred from allocations. See [cacct](cacct.md).

```bash
# Show all jobs
ccontrol show job

# Show specific job
ccontrol show job <job_id>
```

**Example:**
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

#### Show Steps

Display detailed information about job steps.

```bash
# Show specific step
ccontrol show step <job_id>.<step_id>

# Show all steps (requires --all flag)
ccontrol show step --all
```

**Syntax:**
- Step ID format: `jobid.stepid` (e.g., `123.1`, `456.2`)

**Output Fields:**
- **StepId**: Step identifier in format `jobid.stepid`
- **Name**: Step name
- **Partition**: Partition name (inherited from parent job)
- **User**: Username
- **Account**: Account name (inherited from parent job)
- **QoS**: Quality of Service (inherited from parent job)
- **State**: Current step state (PENDING, RUNNING, COMPLETED, FAILED, CANCELLED)
- **TimeLimit**: Time limit for the step
- **ElapsedTime**: Time elapsed since step started
- **NodeList**: Nodes allocated to the step
- **CPUs**: Number of CPUs allocated to the step
- **Memory**: Memory allocated to the step
- **GRES**: Generic resources (GPU, etc.) allocated to the step
- **StartTime**: Time when the step started

**Examples:**

```bash
# Show details of step 1 from job 123
ccontrol show step 123.1

# Show details of step 2 from job 456
ccontrol show step 456.2
```

**Example Output:**
```
StepId=123.1 StepName=task1
Partition=compute Account=research_group QoS=normal
State=RUNNING TimeLimit=01:00:00 ElapsedTime=00:15:30
NodeList=node[01-02] CPUs=8 Memory=4096MB
GRES=gpu:2
StartTime=2025-01-15T10:30:00
```

**Usage Notes:**
- Steps inherit partition, account, and QoS from their parent job
- Use `cqueue --step` for a list view of all steps
- Use `ccontrol show step` for detailed information about a specific step
- Step states include: PENDING, RUNNING, COMPLETED, FAILED, CANCELLED

#### Show Reservations

Display information about reservations.
All registered Crane users can query reservations, including those they are not allowed to use. Administrator privileges are not required; unregistered system users cannot query reservations.

```bash
# Show all reservations
ccontrol show reservation

# Show specific reservation
ccontrol show reservation <reservation_name>
```

**Example:**
```bash
ccontrol show reservation
ccontrol show reservation my_reservation
```

```text
[root@CraneProject CraneSched]# ccontrol show reservation
No reservation is available.
```
#### Show License

Display information about the license.

```bash
# Show all licenses
ccontrol show lic

#  Show specific license
ccontrol show lic <license_name>
```

**Example:**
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

#### Expand Hostnames

Expand a hostlist expression and print one hostname per line. The singular
entity name `hostname` is accepted as an alias. Expansion is performed locally
and does not query the controller.

```bash
ccontrol show hostnames [<hostlist>]
```

**Examples:**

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

When `<hostlist>` is omitted, `ccontrol` uses the first non-empty variable in
this order: `SLURM_JOB_NODELIST`, `SLURM_NODELIST`, `CRANE_JOB_NODELIST`, then
`CRANE_NODELIST`.
This makes the command convenient inside an allocated job:

```bash
ccontrol show hostnames > hostfile
```

The Slurm-compatible form is also available through `cwrapper`:

```bash
scontrol show hostnames 'node[01-03]'
scontrol show hostnames > hostfile
```

Without an explicit hostlist, `scontrol` checks `SLURM_JOB_NODELIST`,
`SLURM_NODELIST`, `CRANE_JOB_NODELIST`, and `CRANE_NODELIST`, in that order.

### Update Commands

#### Update Node

Modify node attributes, typically to drain or resume nodes.

```bash
ccontrol update nodeName=<nodename> state=<state> [reason=<reason>]
```

**Parameters:**

- **nodeName** (required): Name of the node to update
- **state** (required): New state for the node
  - `drain` - Prevent new jobs from being scheduled on the node
  - `resume` - Make node available for scheduling again
  - `future` - Release a FUTURE node's machine binding and keep its definition;
    wait for job allocations and reservations to finish, then stop its craned
- **reason** (required when draining): Reason for draining the node

**Examples:**
```bash
# Drain a node
ccontrol update nodename=crane01 state=drain reason="Maintenance"

# Resume a node
ccontrol update nodename=crane01 state=resume
```

```text
[root@CraneProject CraneSched]# ccontrol update nodename=test_node state=drain reason="test"
Failed to modify node: test_node. Reason: Invalid node name specified..
ERRO[0000] change node state failed:                     
ERRO[0000] command execution failed
```

#### Update Job

Modify job attributes including priority, time limit, comment, and email settings.

```bash
ccontrol update jobid=<job_id> [priority=<priority>] [timelimit=<timelimit>] [comment=<comment>] [mailuser=<email>] [mailtype=<type>] [deadline=<deadline>] [dependency=<dependency>]
```

**Parameters:**

- **jobid** (required): ID of the job to update
- **priority** (optional): New priority value (floating-point number)
- **timelimit** (optional): New time limit (format: HH:MM:SS or D-HH:MM:SS)
- **comment** (optional): New comment string for the job
- **mailuser** (optional): Email address for notifications
- **mailtype** (optional): Type of email notifications (NONE, BEGIN, END, FAIL, TIMELIMIT, ALL)
- **deadline** (optional)：Deadline time(various time formats)
- **dependency** (optional): New dependency expression for pending jobs (replaces existing dependencies; pass empty `dependency=` to clear)

**Examples:**
```bash
# Update job priority
ccontrol update jobid=11 priority=100

# Update time limit
ccontrol update jobid=11 timelimit=01:00:00

# Update multiple attributes
ccontrol update jobid=11 priority=1 timelimit=01:00:00 comment="High priority job"

# Update email notifications
ccontrol update jobid=11 mailuser=user@example.com mailtype=END

# Update or clear job dependencies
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

#### Update Partition

Modify partition access control lists.

```bash
ccontrol update partitionName=<partition> [accounts=<accounts>] [deniedaccounts=<accounts>]
```

**Parameters:**

- **partitionName** (required): Name of the partition to update
- **accounts** (optional): Comma-separated list of accounts allowed to use the partition
- **deniedaccounts** (optional): Comma-separated list of accounts denied from using the partition

**Note:** When AllowedAccounts is set, DeniedAccounts will not take effect.

**Examples:**
```bash
# Allow specific accounts
ccontrol update partition=GPU accounts=research,staff

# Deny specific accounts
ccontrol update partition=CPU deniedaccounts=guest
```

```text
[root@CraneProject CraneSched]# ccontrol update partitionName=test accounts=test_user
ERRO[0000] Modify partition test failed: The entered account does not exist.
ERRO[0000] command execution failed
```

### Hold and Release Commands

#### Hold Job

Hold specified job(s) to prevent them from starting.

The pending reason is `JobHeldUser` for a user hold and `JobHeldAdmin` for
an administrator hold. Jobs submitted with `cbatch --hold` use `JobHeldUser`.
System-generated holds and older persisted holds without operator information
show `JobHeldUser`. The hold source is retained across controller restarts.
Administrators can release any held job. A job owner can release a user-held
job, but cannot change or release an administrator-held job. An administrator
hold replaces an existing user hold and its timer.

```bash
ccontrol hold <job_id> [timelimit=<duration>]
```

**Parameters:**

- **job_id** (required): ID of the job to hold
- **timelimit** (optional): Duration to hold the job (format: HH:MM:SS)

**Examples:**
```bash
# Hold a job indefinitely
ccontrol hold 1

# Hold a job for 1 hour
ccontrol hold 1 timelimit=01:00:00
```

```text
[root@CraneProject CraneSched]# ccontrol hold 1 timelimit=01:00:00
Failed to modify job: 1. Reason: Task #1 was not found in pending queue..
ERRO[0000] hold jobs failed:
ERRO[0000] command execution failed
```

#### Release Job

Release a previously held job.

```bash
ccontrol release <job_id>
```

**Example:**
```bash
ccontrol release 1
```

```text
[root@CraneProject CraneSched]# ccontrol release 1
Failed to modify job: 1. Reason: Task #1 was not found in pending queue..
ERRO[0000] release jobs failed:
ERRO[0000] command execution failed
```

### Create and Delete Commands

#### Create and Delete Dynamic Nodes

FUTURE mapping follows `TLS.Enabled` and supports both encrypted and unencrypted connections; use the same setting on the controller and compute nodes. `cranectld` learns the machine hostname from the candidate in the initial reverse connection request. When TLS is enabled, it also verifies the client certificate. Short hostnames are qualified with `TLS.DomainSuffix` for certificate verification and reverse TLS connections. In this mode, deploy the cluster's shared internal certificate and private key as described in [Node Definitions](../deployment/configuration/config.md#node-definitions); user certificates cannot claim nodes. Both modes verify the mapped address and current session during registration, heartbeat and state updates. Machines can join without a hostname allowlist, configuration edits or a controller restart.

Administrators can create FUTURE placeholders without editing configuration or restarting the controller:

```bash
ccontrol create node NodeName=future[01-02] State=FUTURE CPUs=8 RealMemory=32G Partition=CPU Features=compute
craned -F compute
ccontrol show node future01
```

`NodeName`, `State`, `CPUs`, `RealMemory`, and `Partition` are required.
`Partition` accepts existing partition names separated by commas. `Features` is an optional tag list.
`Sockets` defaults to 1 and must divide the CPU count. Memory without a suffix is in MiB; B, K, M, G, and T are also accepted.
A node is limited to 65536 CPUs and 10T of memory; `ccontrol` and `cranectld` apply the same limits, and YAML node definitions are subject to them as well.
Mapping requires at least the configured CPU count and memory, and a case-insensitive feature match. The memory tolerance is only 0.01G, so set `RealMemory` to the memory the machine actually reports (a nominal 8G machine usually reports less than 8G).
When several unmapped placeholders qualify, a machine that requests no feature prefers nodes without features; then the node closest to the machine's CPU count and memory is chosen; ties are broken by the natural order of node names (`n2` before `n10`).
This version supports FUTURE nodes with CPU, memory, socket, and feature definitions. CLOUD, EXTERNAL, dynamic GRES, and `-Z` registration are not supported.
The compute daemon receives the mapped resource definition from the controller. Scheduling capacity uses the CPU and memory specified at creation, while detected host resources only establish that the machine has enough capacity. Its local configuration must still provide the controller connection and runtime settings. Runtime definitions are persisted without changing `config.yaml` or restarting ctld.

`craned -F` joins asynchronously through the existing configuration and registration flow, initializing resources and recovering jobs after receiving its node definition. The same machine reuses its binding on reconnection and is recognized by its source address if its hostname has changed; reconnecting with another feature keeps the binding and logs a warning. Configuration failures retain that binding and retry through the same flow. While no placeholder matches, craned retries every 2 seconds. A running craned whose node was reset or deleted is told to exit when it reconnects; restart `craned -F` to join again. Each connection has a separate session. After deletion or reassignment, registration, heartbeat, and state updates from an old session are rejected, including when machines share a certificate. Controller restarts restore persisted bindings and establish new sessions. The FUTURE admission protocol requires updating both ctld and craned.

A new node appears as `State=future`; after mapping and registration it carries the `dynamic_future` marker.
Definitions and actual machine mappings are persisted in a `.nodes` file beside the controller database path and restored on controller restart.

To replace the machine bound to a FUTURE node, release its binding with
`State=FUTURE`:

```bash
ccontrol update NodeName=future01 State=DRAIN Reason="replace machine"
# Wait for jobs and reservations to finish, then stop craned on machine A
ccontrol update NodeName=future01 State=FUTURE
# On machine B
craned -F compute
```

This works for both configured and runtime-created FUTURE nodes. The node
returns to `State=future`, retaining its CPU, memory, sockets, features and
partition membership. The old machine mapping and session are removed, and
the node stops contributing to partition resources until it is mapped again.
Binding removal is persisted across controller restarts. Job allocations,
including completing jobs, and reservations prevent reset. Reset is also
refused while the old craned is online; stop it first so it cannot reclaim
the placeholder. Resetting a node that is not mapped is rejected. The drain
state is not kept: the node is schedulable once a new machine is mapped.

```bash
# Drain the node and wait for jobs and reservations to finish
ccontrol update NodeName=future01 State=DRAIN Reason="scale-in"
ccontrol delete node NodeName=future[01-02]
# Equivalent
ccontrol delete node future[01-02]
```

Only nodes created at runtime can be deleted. Job allocations and reservations prevent deletion, and so does an online craned: stop it first.
Batch operations return success or a failure reason for each node. A node may also be named by the hostname of its mapped machine. Successful deletion removes the node from queries and partition membership and updates resource totals.
Nodes defined in the configuration file cannot be deleted with this command.
To reconnect the machine, create a placeholder and restart craned with `-F`.

#### Create Reservation

Create a new resource reservation.

```bash
ccontrol create reservation <name> startTime=<time> duration=<duration> account=<account> [partition=<partition>] [nodes=<nodelist>] [nodeCnt=<count>] [user=<username>] [--flex]
```

**Parameters:**

- **name** (required): Name of the reservation
- **startTime** (required): When the reservation starts (format: YYYY-MM-DDTHH:MM:SS)
- **duration** (required): Length of reservation (format: HH:MM:SS or D-HH:MM:SS)
- **account** (required): Account to associate with the reservation
- **partition** (optional): Partition to reserve resources from
- **nodes** (optional): Specific nodes to reserve (comma-separated list)
- **nodeCnt** (optional): Number of nodes to reserve (used when nodes is not specified)
- **user** (optional): User to associate with the reservation
- **flex** (optional, default `false`): Allow associated jobs to start before the reservation, finish after it, and use other nodes in their partition. Accepts `--flex`, `--flex=true/false`, or `flex=true/false`; also modifiable with `update`.

FLEX jobs require access to the reservation at submission and follow normal job
priority, partition, account, QoS, node and resource constraints. The full requested run
time must fit on the selected nodes without entering another reservation. FLEX
does not guarantee that an arbitrarily long job can start or migrate a running
job between nodes.

New starts must occur before the reservation ends. Allocated FLEX jobs continue
under their own time limits after expiry, and the reservation can be removed
while those jobs are still running. When a reservation is deleted, either
manually or by expiry cleanup, its pending jobs are detached from it and placed
on hold with reason `ReservationDeleted`. The job owner or an administrator can
release this hold, after which the jobs compete for ordinary partition resources.
If a job was already held by an administrator, only an administrator can release
it. The reason remains `ReservationDeleted` until the hold is changed or released.
`show reservation` displays `Flex` and marks retained expired reservations with
`State=EXPIRED`. Ordinary reservations still require the entire job to fit in
their window and cannot be deleted while they have allocated jobs.

**Examples:**
```bash
# Create a reservation with specific nodes
ccontrol create reservation my_reservation startTime=2024-12-01T10:00:00 duration=01:00:00 partition=CPU nodes=crane01,crane02 account=research

# Create a reservation with node count
ccontrol create reservation test_reservation startTime=2024-12-01T14:00:00 duration=02:00:00 partition=GPU nodeCnt=2 account=staff user=alice
```

```text
[root@CraneProject CraneSched]# ccontrol create reservation test_reservation duration=01:00:00 partition=test_partition nodes=test_node account=test_account
ERRO[0000] missing required fields: starttime          
ERRO[0000] command execution failed
```

#### Update Reservation

Only administrators can update an existing reservation. Omitted attributes are unchanged. Times, nodes, access lists and FLEX can be updated; the partition cannot be modified.

Specify each attribute only once, including aliases and different capitalization of the same name.

```bash
ccontrol update reservationName=<name> [startTime=<time>] [endTime=<time> | duration=<duration>] [nodes=<hostlist>] [account=<list>] [user=<list>] [flex=true|false]

ccontrol update reservationName=class duration=03:00:00
ccontrol update reservationName=class flex=false
ccontrol update reservationName=class account=students,teachers user=
ccontrol update reservationName=class nodes=node[1-4]
```

- `startTime` can only be changed before the reservation starts and cannot be in the past. Changing only the start preserves the original duration.
- `duration` is the total duration from the reservation start, in `[days-]HH:MM:SS` format. It cannot be combined with `endTime`. The end must be later than both the start and the current time; expired reservations cannot be updated.
- `nodes` replaces the complete node list and must not be empty. Nodes must exist and, when the reservation has an assigned partition, belong to that partition. Node-count selection and incremental node lists are not supported.
- An ordinary reservation cannot remove nodes used by its allocated jobs. FLEX jobs keep their existing allocation when nodes are removed; those nodes lose reservation protection while the jobs continue to occupy physical resources. Node changes may leave pending jobs unable to fit the new node list; these jobs stay queued. After a controller restart, recovery still validates the current node list and resource capacity; jobs that no longer fit may fail recovery. Combining node and time changes applies each constraint separately. Disabling FLEX in the same update still checks pending and allocated jobs against the final node list and time window.
- `account` / `user` replace the respective complete list. Prefix names with `-` for a deny list; do not mix allowed and denied names in one field. An empty value removes that restriction, but at least one user or account list must remain. `accounts` / `users` are also accepted.
- Access-list updates apply to subsequent submission permission checks. Jobs that already passed this check retain access, including pending and running jobs, requeued jobs and remaining array tasks. Restarting the controller does not revoke that access. Administrators must cancel existing jobs separately if they want to stop them. Unlike Slurm, an update is not rejected because an existing job's user or account is removed from the allowed list or added to a deny list.
- Shortening an ordinary reservation window checks pending jobs' time limits and BeginTime, and allocated jobs' end times. It does not recheck pending jobs' node requirements, including when nodes are changed in the same update. Disabling FLEX additionally checks pending jobs' node restrictions and resource capacity, and allocated jobs' actual nodes, against the final reservation. Errors identify the conflicting job.
- Time changes cannot conflict with other reservations or running jobs belonging to another reservation instance or no reservation. Added nodes must not have another reservation or any running job overlapping the updated window, including jobs of the same FLEX reservation. Errors identify the conflicting reservation or job and node. Validation failures leave all fields unchanged. Successful updates preserve the reservation identity and job bindings, and the updated node list is restored after restart.

The Slurm adapter supports `scontrol update ReservationName=class Duration=180 Flags=FLEX`,
where a numeric Duration is in minutes. Use `Flags=-FLEX` to disable FLEX;
`Flags=+FLEX`, `Flags+=FLEX` and `Flags-=FLEX` are also supported. Access-list updates currently
accept complete allowed lists only. Slurm incremental lists (`Users+=`, `Users-=`,
or signed names) and relative duration changes are not supported. `Nodes=<hostlist>` replaces the complete node list; `Nodes+=` and `Nodes-=` are not supported.

#### Delete Reservation

Delete an existing reservation.

```bash
ccontrol delete reservation <name>
```

**Example:**
```bash
ccontrol delete reservation my_reservation
```

```text
[root@CraneProject CraneSched]# ccontrol delete reservation test_reservation
ERRO[0000] Failed to delete reservation: Reservation test_reservation not found.
ERRO[0000]
ERRO[0000] command execution failed
```

### Reset Commands (Advanced Operations)

Administrator-only maintenance commands intended for initial cluster installation, upgrade recovery, and other special operational scenarios.

```bash
ccontrol reset <target> [<value>]
```

| Target | Description |
| --- | --- |
| `next-job-id [<value>]` | Set the next job ID (defaults to `1`) and reset step ID counters |
| `next-job-db-id [<value>]` | Set the next internal job database ID (defaults to `1`) |
| `next-step-db-id` | Reset the global step database ID to `1` and clear per-job step ID counters |
| `partition-acl` | Restore all partition ACLs to the loaded configuration defaults |
| `job-history` | Clear job and step records in EmbeddedDB (does not affect MongoDB) |

!!! note "Note on `next-job-db-id`"
    `next-job-db-id` is intended for initial installation or restoring counters into an empty EmbeddedDB. On a cluster with active or historical jobs, it should **not be decreased** (the new value should stay above existing `job_db_id` values) to avoid record collisions or accounting query issues; omitting `<value>` resets it to `1`. Lowering remains permitted only for rare maintenance scenarios.

## JSON Output

All commands support JSON output format using the `--json` flag:

```bash
ccontrol --json show node
ccontrol --json show partition CPU
ccontrol --json show job 12345
```

This is useful for scripting and automation purposes.

## Permission Requirements

Different operations require different permission levels:

| Operation | Permission Required |
|-----------|-------------------|
| Show commands | User can view their own jobs; admin can view all |
| Show reservation | All registered Crane users; permission to use the reservation is not required |
| Update node | Administrator only |
| Update partition | Administrator only |
| Update reservation | Administrator only |
| Update job | Job owner or administrator |
| Hold/Release job | Job owner or administrator |
| Create reservation | Administrator or authorized user |
| Delete reservation | Reservation creator or administrator |
| Reset commands | Administrator only (advanced operations) |

## Use Cases

### Node Maintenance

```bash
# Drain node for maintenance
ccontrol update nodename=crane01 state=drain reason="Hardware upgrade"

# After maintenance, resume node
ccontrol update nodename=crane01 state=resume
```

### Job Priority Management

```bash
# Increase priority for urgent job
ccontrol update jobid=1234 priority=1000

# Extend time limit for long-running job
ccontrol update jobid=1234 timelimit=10:00:00
```

### Resource Reservation

```bash
# Reserve nodes for scheduled maintenance window
ccontrol create reservation maint_window startTime=2024-12-15T02:00:00 duration=04:00:00 partition=ALL nodes=crane[01-10] account=admin

# Delete reservation when no longer needed
ccontrol delete reservation maint_window
```

## Related Commands

- [cinfo](cinfo.md) - View cluster resource status
- [cqueue](cqueue.md) - View job queue
- [cacctmgr](cacctmgr.md) - Manage accounts and users
- [cbatch](cbatch.md) - Submit batch jobs
- [ccancel](ccancel.md) - Cancel jobs
