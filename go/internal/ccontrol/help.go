/**
 * Copyright (c) 2025 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package ccontrol

import (
	"fmt"
	"github.com/PKUHPC/CraneSched/go/internal/util"
)

func showHelp() {
	commandName := "ccontrol"
	traceTargets := "online craned nodes"
	reservationAccess := "Account/User replace the respective list. Prefix names with '-' to deny access."
	if util.IsSlurmOutputMode() {
		commandName = "scontrol"
		traceTargets = "online nodes"
		reservationAccess = "Accounts/Users accept complete allowed lists only. Signed names are unsupported."
	}
	help := fmt.Sprintf(`CraneSched Control Tool (%s) - version %s

USAGE: %s <ACTION> <ENTITIES> [OPTIONS]

ACTIONS:
  show      - Display information about entities
  update    - Modify attributes of entities
  hold      - Hold entities
  release   - Release previously held entities
  create    - Create entities
  delete    - Delete entities
  reset     - Reset internal counters/state (advanced admin only)

ENTITIES:
  node        - Compute nodes
  partition   - Node partitions
  job         - Jobs
  reservation - Reservations
  lic         - Licenses
  hostnames   - Expand a hostlist expression
  trace       - Runtime tracing configuration
  config      - Configuration file contents

COMMANDS:
  show node [<nodename>]
    Show information about compute nodes.
    If no node name is specified, information for all nodes will be displayed.

  show partition [<partition>]
    Show information about partitions.
    If no partition name is specified, information for all partitions will be displayed.

  show job [jobid]
    Show information about jobs.
    If no job ID is specified, information for all jobs will be displayed.

  show reservation [<reservationName>]
    Show information about reservations.
    If no reservation name is specified, information for all reservations will be displayed.
  
  show lic [<licenseName>]
   Show information about licenses.
   if no license name is specified, information for all licenses will be displayed.

  show hostnames [<hostlist>]
    Expand a hostlist expression and print one hostname per line.
    If omitted, use SLURM_JOB_NODELIST, SLURM_NODELIST, CRANE_JOB_NODELIST, or CRANE_NODELIST when set; otherwise print all configured node hostnames.

  show trace
    Show runtime tracing configuration and the compiled tracing limit.

  show config
    Show the contents of the configuration file.

  update nodeName=<nodename> state=<state> [reason=<reason>]
    Update attributes of a node.
    state: Valid states are 'drain', 'resume', 'future', 'on', 'off', 'sleep' or 'wake'
    reason: Required when setting state to 'drain'
    future: Release a FUTURE node's machine binding while preserving its definition.
            Stop its craned first; jobs and reservations must have finished.

  update jobid=<jobid> [priority=<priority>] [timelimit=<timelimit>] [comment=<comment>] [mailuser=<mailuser>] [mailtype=<mailtype>] [deadline=<deadline>] [dependency=<dependency>]
    Update attributes of a job.
    job/jobid: ID of the job to update
    priority: New priority value
    timelimit: New time limit for the job
    comment: New comment for the job
    mailuser: New mailuser for the job
    mailtype: New mailtype for the job
    deadline: New deadline for the job
    dependency: New dependency expression for the job (empty value clears dependencies)

  update partitionName=<partition> [accounts=<accounts>] [deniedaccounts=<accounts>]
    Update partition attributes.
    accounts: List of accounts allowed to use the partition
    deniedaccounts: List of accounts denied from using the partition

  update trace [--enabled true|false] [--level basic|detailed|debug] [--no-propagate]
    Update runtime tracing config on ctld and, by default, %s.

  update reservationName=<name> [startTime=<time>] [endTime=<time> | duration=<duration>]
                               [nodes=<hostlist>] [account=<accounts>] [user=<users>] [flex=<bool> | --flex]
    Update a reservation without changing its partition or identity.
    Nodes replaces the complete non-empty node list; NodeCnt and incremental updates are unsupported.
    Ordinary reservations cannot remove nodes used by their allocated jobs; FLEX jobs keep running.
    A node-only update leaves pending jobs queued even if they no longer fit the reservation.
    StartTime can only change before the reservation starts; its duration is preserved.
    %s
    Empty Account/User clears that list; at least one access list must remain.
    Access-list changes affect future submission checks; admitted jobs retain access.
    Shortening a non-FLEX window or disabling FLEX is rejected if existing jobs cannot fit.

  hold <jobid> [timelimit=<duration>]
    Hold specified job(s).
    timelimit: Duration to hold the job (e.g., 1:00:00 for 1 hour)

  release <jobid>
    Release a previously held job.

  suspend <jobid>
    Suspend specified running job(s) by freezing their processes while keeping allocated resources.

  resume <jobid>
    Resume previously suspended job(s).

  create node NodeName=<hostlist> State=FUTURE CPUs=<count> RealMemory=<size>
              Partition=<partition-list> [Sockets=<count>] [Features=<feature-list>]
    Create FUTURE placeholders in existing partitions. RealMemory defaults to MiB;
    suffixes B, K, M, G and T are supported. Sockets defaults to 1.

  delete node <hostlist>|NodeName=<hostlist>
    Delete nodes created at runtime. Stop their craned first;
    nodes must have no allocated or completing jobs or reservations.

  create reservation <name> [startTime=<time>] [duration=<duration>] [partition=<partition>]
                    [nodes=<nodelist>] [account=<account>] [user=<username>] [flex=<bool> | --flex]
    Create a new reservation.
    name: Name of the reservation
    startTime: Time when reservation starts
    duration: Length of reservation
    partition: Partition to reserve
    nodes: List of nodes to reserve
    account: Account to associate with the reservation
    user: User to associate with the reservation
    nodeCnt: Number of nodes to reserve (valid when nodes is not specified)
    flex: Allow early starts, execution beyond the reservation end, and nodes outside the reservation.
          Other reservations remain protected. New jobs must start before this reservation ends.

  delete reservation <name>
    Delete an existing reservation.

  reset <target> [<value>]
    Advanced admin maintenance commands (for initial setup or special recovery):
      next-job-id [<value>]     Set next job ID (default 1) and reset step ID counters.
      next-job-db-id [<value>]  Set next job_db_id (default 1). Should not be decreased on clusters
                                with existing jobs/history; lowering is retained for special maintenance only.
      next-step-db-id           Reset next step DB ID to 1 and clear per-job step ID counters.
      partition-acl             Restore partition ACLs to the loaded configuration defaults.
      job-history               Clear job/step records in EmbeddedDB (does not affect MongoDB).

GLOBAL OPTIONS:
  --help, -h     Display this help message
  --version, -v  Show version information
  --json, -J     Format output as JSON
  --config, -C   Specify an alternative configuration file
  
`, commandName, util.Version(), commandName, traceTargets, reservationAccess)
	fmt.Println(help)
}
