# Job Steps

**Job steps are sub-execution units within a job that allow multiple execution phases or concurrent tasks within a single job allocation.**

## What are Steps?

A step is a distinct execution unit that runs within the context of a parent job. Instead of allocating resources for each individual task, you can allocate resources once (as a job) and then run multiple steps within that allocation. This approach is more efficient and provides better control over resource utilization.

### Key Characteristics

- **Resource Sharing**: Steps share the resources allocated to the parent job
- **Independent Execution**: Each step can have its own command, resource requirements, and lifecycle
- **Flexible Scheduling**: Steps can run sequentially or in parallel within the job's resource limits
- **Simplified Management**: Steps automatically inherit job properties like partition, account, and QoS

---

## Step Types

CraneSched distinguishes between three types of steps:

### 1. DAEMON Step (step_id=0)

- **Purpose**: Resource holder for the job lifetime
- **Lifecycle**: Lives for the entire duration of the job
- **Execution**: Does not execute user code
- **Creation**: Automatically created by the system for every job
- **Use Case**: Internal resource management and job coordination

### 2. PRIMARY Step (step_id=1)

- **Purpose**: Main execution unit of the job
- **Lifecycle**: Runs the primary job task
- **Execution**: Executes the command/script specified at job submission
- **Creation**: Automatically created for every job
- **Use Case**: For batch jobs, runs the submitted script; for interactive jobs, runs the user shell

### 3. COMMON Step (step_id≥2)

- **Purpose**: Additional interactive steps
- **Lifecycle**: Can be launched dynamically during job execution
- **Execution**: Runs user-specified commands
- **Creation**: Created by users via `crun` within a job allocation
- **Use Case**: Running multiple parallel or sequential tasks within a job

---

## GRES Requests and Inheritance

`--gres` specifies generic resources **per node**, with the same syntax for jobs and COMMON steps. For example, `-N 2 --gres=gpu:1` requests one GPU on each of two nodes, for a total of two. It does not request one GPU for the entire job, nor does it multiply the request by the number of tasks on each node.

| Example | Meaning |
|---------|---------|
| `gpu`, `gpu:1` | One GPU per node, with no type constraint |
| `gpu:a100`, `gpu:a100:1` | One a100 GPU per node |
| `gpu:2080ti` | One 2080ti GPU per node; type names may start with digits |
| `gpu:a100:2,fpga:1` | Two a100 GPUs and one FPGA per node |
| `none` | Explicitly request no GRES |
| `gpu:0` | Explicitly request zero; zero does not restore default inheritance |

Counts support case-insensitive `K/M/G/T/P` suffixes: `K` and `KiB` multiply by 1024, while `KB` multiplies by 1000; the other suffixes follow the same convention. These suffixes represent **resource counts**, not device memory. Negative counts, fractions, empty fields, and integer overflow are rejected. Typed and untyped requests for the same resource cannot be mixed.

Within one list, the last nonzero count for each resource/type takes effect; zero entries do not clear an earlier nonzero entry. For example, `gpu:4,gpu:2` requests 2, while `gpu:4,gpu:0` still requests 4. The total is checked for overflow after the final count for each type has been determined; every individual input count must still be valid. Repeated types in `--gpus-per-node` also contribute only their final counts to the total.

For newly submitted COMMON steps not using external-launcher mode:

- All GRES request sources omitted: inherit the parent job's GRES request. For `crun`, this requires `--gres`, `--gpus-per-node`, `SLURM_GRES`, and `SLURM_GPUS_PER_NODE` to be unset.
- An explicitly empty request after source selection and resource merging (for example, `none` or all-zero GRES with no GPU alias request): do not inherit GRES.
- Explicit nonempty request: use only the specified resources, without adding other GRES from the parent job. The request must still fit within the parent allocation.

When recovering existing steps, the controller preserves the stored requests and actual allocations instead of reapplying submission-time default inheritance.

A recovered parent job can still accept new COMMON steps that omit GRES: inheritance uses the parent's previously accepted request and remains bounded by its actual allocation. Explicit resource requests are still checked against current admission rules. Comparisons with historical parent requests use their effective counts, so a valid request is not rejected solely because the historical total is smaller than its recorded typed counts. Per-type, CPU/memory, and actual allocation limits still apply. Historical requests are not rewritten, and no additional cluster resources are requested.

Pending COMMON steps within the same job are processed in FIFO order. If the head step is waiting for a GPU, a CPU-only step behind it also waits even when CPUs are available. Steps that do not need GRES should explicitly specify `--gres=none` and have no GPU alias request. This avoids inheriting GPUs for that step, but does not let it bypass an already blocked head step.

### Controller Restart While Steps Are Waiting

An interactive COMMON step becomes eligible for scheduling only after the controller confirms that CraneForeD has received its step ID. That confirmation must be persisted before it takes effect; unconfirmed steps are not scheduled. Confirmed Pending steps are restored to the scheduling queue in their original acceptance order after a controller restart, provided the parent still accepts steps and the records are valid. Waiting steps do not reserve resources and wait for nodes in the parent allocation to reconnect. Once resources are available, FIFO scheduling resumes without resubmission. Persisted task prolog/epilog settings are retained and executed through the normal launch path.

A step allocation is notified to CraneForeD only after its runtime state and task layout are independently persisted and every target node has accepted the allocation. After a controller restart, allocation success and task layout are never resent. If a client is still waiting for its allocation, reconnection receives an explicit cancellation and cleanup of the allocated resources. Established running sessions are not canceled by this reconnect rule and do not receive duplicate allocations.

CraneForeD reports still-waiting steps on reconnection. The controller checks their recorded owner frontend and state. Canceled, finished, missing records and requests waiting on an already allocated step are terminated explicitly rather than waiting indefinitely. New interactive steps require the matching CraneForeD to support step-ID receipt confirmation; an older CraneForeD cannot be treated as having received the ID, so new submissions fail explicitly. When connected to an older controller that lacks this confirmation protocol, waiting sessions are explicitly canceled and unconfirmed submissions are not retried.

Client exit, elapsed submission replies, and explicitly canceled steps are never restarted as new requests. Legacy records whose allocation notification was not received do not receive fabricated allocation success or task layouts. Failed recovery or cleanup also never converts a request into a new job submission.

### Native Usage

Specify resources with `--gres` in `cbatch`, `calloc`, `crun`, or `ccon`. The native script directive for `cbatch` is `#CBATCH`:

```bash
#!/bin/bash
#CBATCH --gres=gpu:a100:2
#CBATCH --nodes=1
./my_program
```

`#CBATCH` directives start at the beginning of a line and support quoting and multiple options on one line. All directives must appear at the beginning of the script: after the first nonempty, non-comment command, subsequent directives are no longer parsed and are retained only as comments. Blank lines, comments, and the shebang do not end the directive section. Within that section, the last occurrence of the same GRES option takes effect, and command-line arguments override the corresponding GRES script options.

In native directives, options requiring an argument accept values starting with `-`, such as `--output -result.log`. A `#` inside a value is preserved literally, as in `--output=job#1.out`; options after a separate `#` comment introducer are not parsed. `--extra-attr` accepts a bare JSON object or JSON wrapped in outer quotes, for example `--extra-attr {"key":"value"}`.

In `cbatch`, `calloc`, and `crun`, `--gpus-per-node` can be combined with other available non-GPU GRES such as FPGAs, but not with a GPU request in `--gres` or a positive `shard` request. `ccon` does not support `--gpus-per-node`; use `--gres` instead.

### Compatibility Entry Points

The following compatibility environment variables can supply GRES option defaults:

| Command | Compatibility Environment Variables |
|---------|-------------------------------------|
| `cbatch` | `SBATCH_GRES`, `SBATCH_GPUS_PER_NODE` |
| `calloc` | `SALLOC_GRES`, `SALLOC_GPUS_PER_NODE` |
| `crun` | `SLURM_GRES`, `SLURM_GPUS_PER_NODE` |

For each option, `cbatch` selects the final value in order of precedence: command line, compatibility environment variable, then script. For `calloc` and `crun`, command-line values take precedence over their respective compatibility environment variables. Parsing occurs after selection; overridden resource values are not validated. `ccon` uses explicit arguments and does not automatically read these compatibility variables. Each command reads only its corresponding resource environment-variable prefix shown above. Unsupported GPU resource environment options cause an explicit error rather than being silently ignored.

## External Launcher Steps

Within an existing allocation, `crun --external-launcher` creates a COMMON step for an MPI launcher such as Hydra. This is an execution mode, not a fourth step type.

- One launcher task runs on every node allocated to the parent job; the launcher then creates the actual MPI ranks.
- Each launcher can access the parent's full allocation on its node. It does not deduct resources from the pool available to ordinary steps or request additional cluster resources. Ordinary steps can overlap with it, so avoid CPU, memory, or GPU contention.
- When GRES is omitted, a recovered historical parent allocation can also launch an external-launcher step; it is not rejected solely because the parent request does not satisfy new submission policies. Explicit resource inputs are still validated, and execution still uses the parent's full allocation.
- This mode uses the parent's full node allocation; ordinary step task-count options should not be used to set the MPI rank count. The parent's lifetime and deadline still apply.
- With `EnableSlurmCompatibleEnv` enabled, the step exports `SLURM_EXTERNAL_LAUNCHER=1`. The frontend can also detect the mode from this variable; see [crun](../command/crun.md) for accepted values.

The launcher should pass the option through the deployed Slurm compatibility entry point, such as `cwrapper srun`. Both frontend and backend must include this feature. The actual MPI launch method still depends on the MPI runtime and cluster configuration.

## Step ID Format

Steps are identified using a two-part format:

**Format**: `jobid.stepid`

**Examples**:
- `123.0` - DAEMON step of job 123
- `123.1` - PRIMARY step of job 123
- `123.2` - First COMMON step of job 123
- `456.3` - Second COMMON step of job 456

This format is used consistently across all CraneSched commands that support step operations.

---

## Step Lifecycle

Steps progress through the following states:

```
PENDING → RUNNING → COMPLETED
               ↓
         FAILED/CANCELLED
```

### Step States

- **PENDING**: Step is waiting for resources within the parent job
- **RUNNING**: Step is actively executing
- **COMPLETED**: Step finished successfully
- **FAILED**: Step terminated with an error
- **CANCELLED**: Step was cancelled by user or system

---

## Step vs Job

| Aspect | Job | Step |
|--------|-----|------|
| Resource Allocation | Allocates resources from cluster | Uses resources from parent job |
| Partition | Must specify partition | Inherits from parent job |
| Account | Must specify account | Inherits from parent job |
| QoS | Must specify QoS | Inherits from parent job |
| ID Format | Integer (e.g., 123) | jobid.stepid (e.g., 123.2) |
| Creation | via cbatch, crun, calloc | via crun within job allocation |
| Independence | Fully independent | Depends on parent job |
| Lifecycle | Independent lifetime | Cannot outlive parent job |

---

## When to Use Steps

### Use Steps When:

1. **Running Multiple Tasks in Sequence**
   - Pre-processing → Computation → Post-processing workflows
   - Each task needs different resource configurations
   - You want to keep all tasks under one job allocation

2. **Parallel Task Execution**
   - Running multiple independent computations simultaneously
   - Testing different parameters or configurations in parallel
   - Resource-efficient parallel workflows

3. **Interactive Computing Sessions**
   - Allocating resources once with `calloc`
   - Running various tools and commands interactively
   - Dynamically launching tasks as needed

4. **Resource Efficiency**
   - Reducing scheduler overhead by using one job allocation
   - Maximizing utilization of allocated resources
   - Avoiding repeated allocation/deallocation cycles

### Use Separate Jobs When:

- Tasks have completely different resource requirements (partition, account, QoS)
- Tasks need to run at different times or have different priorities
- Tasks should be billed to different accounts
- Maximum isolation between tasks is required

---

## Usage Examples

### Example 1: Basic Step Workflow

```bash
# Allocate resources for interactive use
calloc -N 2 -c 8 --mem 4G -t 2:00:00

# Now CRANE_JOB_ID is set, and crun will create steps
# Run preprocessing step
crun -N 1 -c 4 ./preprocess.sh input.dat

# Run multiple computation steps in parallel
crun -N 1 -c 8 ./compute.sh part1 &
crun -N 1 -c 8 ./compute.sh part2 &
wait

# Run postprocessing step
crun -N 2 -c 4 ./postprocess.sh results
```

### Example 2: Monitoring Steps

```bash
# In another terminal, monitor the steps
cqueue --step -j 12345

# View detailed information about a specific step
ccontrol show step 12345.2

# Check step status with custom format
cqueue --step --format "%i %n %t %e %L"
```

### Example 3: Managing Steps

```bash
# Cancel a specific step (others continue running)
ccancel 12345.2

# Cancel multiple steps
ccancel 12345.2,12345.3

# Cancel all steps (entire job)
ccancel 12345
```

### Example 4: Step-Aware Scripts

```bash
#!/bin/bash
# script.sh - Detects if running as a step

if [ -n "$CRANE_STEP_ID" ]; then
    echo "Running as step $CRANE_STEP_ID of job $CRANE_JOB_ID"
    echo "Resources allocated to this step"
else
    echo "Running as standalone job $CRANE_JOB_ID"
    echo "Primary job execution"
fi

# Run computation
./my_program
```

### Example 5: Parameter Sweep with Steps

```bash
# Allocate resources once
calloc -N 4 -c 16 -t 4:00:00

# Run parameter sweep as parallel steps
for param in 0.1 0.5 1.0 2.0 5.0; do
    crun -N 1 -c 4 ./simulate --param=$param &
done
wait

# Collect results
crun -N 1 ./collect_results.sh
```

---

## Best Practices

1. **Allocate Sufficient Resources**: Ensure the job allocation has enough resources for all planned steps

2. **Monitor Step Progress**: Use `cqueue --step` to track step execution and resource usage

3. **Handle Step Failures**: Implement error handling in scripts to manage step failures gracefully

4. **Resource Planning**: Plan step resource requirements to maximize parent job utilization

5. **Use Descriptive Names**: Name your steps clearly for easier monitoring and debugging

6. **Clean Up**: Cancel unwanted steps explicitly rather than waiting for them to timeout

7. **Log Management**: Direct step output to separate log files for easier debugging

---

## Limitations and Considerations

- **Resource Constraints**: Steps cannot request more resources than available in the parent job
- **Job Dependency**: Steps cannot outlive the parent job
- **No Property Override** :Steps cannot change partition, account, or QoS from parent job
- **Scheduler Overhead**: Very large numbers of short-lived steps may create scheduling overhead
- **Time Limits**: Steps must complete within the parent job's time limit

---

## Related Commands

- [crun](../command/crun.md) - Run interactive tasks and create steps
- [calloc](../command/calloc.md) - Allocate resources for step execution
- [cqueue](../command/cqueue.md) - Query step information with `--step` flag
- [ccancel](../command/ccancel.md) - Cancel steps
- [ccontrol](../command/ccontrol.md) - Control and query step details
