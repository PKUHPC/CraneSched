# MPI runtime layout

The supervisor selects an `mpi::Runtime` through `CreateRuntime()`. Task launch,
environment merging and peer delivery use that interface without depending on a
particular MPI vendor. `--mpi=pmi2` selects the PMI runtime, which negotiates
PMI-1.1 or PMI-2.0 on each application's channel; `--mpi=pmix` selects PMIx.
Vendor selectors and SDK library paths remain part of the user's environment.

| Path | Responsibility |
| --- | --- |
| `Runtime.*`, `PmixPluginLoader.*`, `PmixPluginApi.h` | Runtime selection, on-demand `dlopen` loading of `libcrane_mpi_pmix.so`, task channel ownership and replacement of inherited protocol identity |
| `StepControlClient.*`, `EndpointRendezvous.*` | Protocol-independent endpoint exchange and step termination |
| `PMI/Codec.*` | Shared PMI-1 and PMI-2 wire framing, parsing and integer helpers |
| `PMI/Server.*`, `PMI/ServerProtocol.cpp`, `PMI/ServerCollective.cpp` | PMI runtime adapter, local channels, step topology, PMI-1/2 dispatch, KVS visibility, distributed fences and Ring scans |
| `PMI/Client/` | Native C++ `libpmi` / `libpmi2` clients, public C headers and shared FD transport |
| `Pmix/Plugin.cpp`, `Pmix/Server.*`, `Pmix/Namespace.cpp`, `Pmix/ModexManager.*` | Dynamically loaded PMIx plugin (`libcrane_mpi_pmix.so`), runtime adapter, lifecycle, namespace metadata, host operations and direct-modex completion |
| `Pmix/Collective/`, `Pmix/Transport/` | Collective state and gRPC/UCX transport |

The PMIx backend is built as a dynamically loaded plugin (`libcrane_mpi_pmix.so`,
installed under `${libdir}/crane/mpi`) so `csupervisor` has no `DT_NEEDED`
dependency on `libpmix.so` or `libucp.so`. Only steps requesting `--mpi=pmix`
`dlopen` the plugin, keeping non-MPI and `--mpi=pmi2` steps isolated from
shared-filesystem stalls on PMIx runtime libraries. Set `CRANE_PMIX_PLUGIN_PATH`
in the `craned` service environment only when overriding the default plugin
location.

The PMI codecs have one implementation shared by the server and client. The
installed `libpmi.so.0` and `libpmi2.so.0` ABIs and `crane/pmi1/pmi.h` /
`crane/pmi2/pmi2.h` paths are independent of the source layout.
`CRANE_ENABLE_PMI2` controls both PMI wire versions and their client libraries;
`CRANE_ENABLE_PMIX` and `CRANE_ENABLE_UCX` retain their existing roles.

The PMI-1 client installs under `${libdir}/crane/pmi1`, separately from Slurm's
libraries. It uses the inherited `PMI_FD` channel, supports singleton operation,
KVS/commit/barrier, finalization, abort and actual local clique membership from
`CRANE_PMI_LOCAL_RANKS` (falling back to `CRANE_GTIDS` / `SLURM_GTIDS`). KVS puts reach the server immediately; the barrier publishes the
round. Dynamic process creation and name services return an unsupported result.
Open MPI's `s1` plugin can link this standard C ABI directly; no replacement of
the MPI SDK itself is needed. Select the private library directory explicitly.

## Endpoint exchange and lifetime

The scheduler registers a rendezvous before allocating a live MPI step and
erases it at terminal cleanup. Announcements must match the job, step, protocol
and ordered allocation. Identical retries are accepted; conflicting endpoints
are rejected. PMIx endpoints are opaque bytes because a UCX address need not be
UTF-8. Fanout shares one immutable snapshot and performs RPCs outside scheduler
and step-map locks. Recovery restores the rendezvous for configuring steps
before processing new readiness reports.

PMI validates the full address list and opens channels only to its parent and
children. PMIx publishes all peer addresses first. Direct modex, tree and ring
collectives create and reuse a gRPC stub or UCX endpoint on first access to
each peer, including peers outside the full-step collective topology.
The UCX loop creates endpoints and posts sends alongside receive progress.
This keeps worker access serialized even on single-threaded UCX builds.

PMI uses one local I/O loop and a separate collective thread per step, not one thread
per rank. PMI-1 and PMI-2 handlers share the KVS, fence and finalization state. Ring and
Fence have independent rounds and share the collective worker. Ring exchanges
subtree summaries. Each Fence streams bounded chunks of the current round's
KVS updates in both directions. Each node publishes the updates after the
exchange completes and retains the last delta for retries.
Polling buffers and encoded process mappings are reused across requests.
Initialization deadlines start on first client contact. Non-MPI commands run
under `--mpi=pmi2` that never contact PMI exit normally without triggering a PMI
failure (matching `--mpi=pmix` and Slurm `srun --mpi=pmi2`). Once any rank
contacts PMI, an unfinalized exit or disconnect fails the step, using a
dedicated termination source that becomes Failed (including failures during
Starting). Running tasks use KillWait escalation. A prior user cancellation
remains Cancelled. When the originating rank exits naturally with a nonzero exit
code before Finalize, accounting retains that natural nonzero exit code
(matching `crun`) while still propagating `mpi_failure` to terminate peer nodes;
collateral peer/sibling exits (such as secondary `PMI2_Init` errors after a
remote abort closes `PMI_FD`), zero exits without Finalize, cleanup signals from
MPI teardown, and pre-launch MPI failures record `EC_MPI_ERR` (331) so they
cannot override the originating exit code.

Modex requests are indexed by sequence. Response, transport failure, timeout and
shutdown all remove a pending request before completing it; callbacks run outside
the pending-state lock. A rejected request retains callback ownership at the
caller. Late transport callbacks capture shared pending state instead of the
manager. Successful response data remains owned until PMIx invokes its release
callback. Collective shutdown similarly detaches state before invoking callbacks.

## Protocol sources and upgrades

`protos/mpi/Mpi.proto` owns common process identities and endpoint exchange;
`Pmi.proto` owns PMI peer fences, Ring scans and aborts; `Pmix.proto` owns PMIx peer traffic.
These are scheduler control messages. Application PMI-1/PMI-2 wire protocols and
the PMIx client ABI are separate contracts. C++ and Go generation preserve the
source hierarchy under their generated output roots.

The endpoint RPCs and MPI protobuf service packages replace the previous internal
PMI-2/PMIx RPC names. Upgrade controller, compute daemons, supervisors and generated
clients together after draining MPI steps; mixed versions of these internal RPCs
are not supported.

Regression tests live under `test/MPI/`: environment merging, endpoint validation,
PMI client/server round trips and PMIx completion/lifetime tests. Build them with
the repository's `crane_unit_tests` target and run them through CTest.
