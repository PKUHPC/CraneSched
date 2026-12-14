# Native PMI-2 launch

`crun --mpi=pmi2` directly starts MPI ranks using a per-step Supervisor runtime
that negotiates PMI-2 or PMI-1.1 from the client handshake. Select the PMIx server
with `--mpi=pmix`. `pmi2` selects CraneSched's process-management runtime; the
client handshake determines the PMI wire protocol, not the MPI vendor name.

`CRANE_ENABLE_PMI2` defaults to ON and is independent of `CRANE_ENABLE_PMIX`.
When disabled, steps selecting `--mpi=pmi2` are rejected, including PMI-1.1
clients using that runtime. Because this release replaces the previous internal
PMIx `BroadcastPmixPort` RPC with unified MPI endpoint RPCs, mixed-version
`cranectld` and `craned`/`csupervisor` nodes are not wire compatible for MPI
steps during a rolling upgrade. Drain active MPI steps before upgrading, then
upgrade the controller, compute daemons/supervisors, and `crun` frontends
together to matching versions.

The `craned` package includes CraneSched's native PMI-2 client. The build installs `libpmi2.so`, exporting the standard PMI-2 interface and the `PMIX_Ring` extension, under
`${CMAKE_INSTALL_PREFIX}/${CMAKE_INSTALL_LIBDIR}/crane/pmi2/`, and the public
header under `${prefix}/include/crane/pmi2/`. This library is for PMI-2 clients;
MPI implementations using PMI-1.1 use their own PMI client over `PMI_FD`. This
private directory preserves system PMI installations; no Slurm daemon is required.

Compile with the intended MPI wrapper, deploy its runtime libraries to every
compute node, and launch the application directly:

```bash
crun -N 2 -n 4 --ntasks-per-node=2 --mpi=pmi2 ./mpi_application
```

For Intel MPI, point `I_MPI_PMI_LIBRARY` at the installed PMI-2 client, for example
`/usr/lib64/crane/pmi2/libpmi2.so` (Intel MPI 2017/2018 also requires `I_MPI_PMI2=1`).
Validate the exact Intel version, actual loaded client and selected transport.
MPICH uses whichever PMI-1.1 or PMI-2 interface was enabled in its build. Open MPI 4
needs its PMI direct-launch component built with PMI-2; select `OMPI_MCA_ess=pmi` when
necessary. PMIx-only installations should use `--mpi=pmix`. Keep application
library paths consistent with the compiler wrapper and avoid mixing multiple MPI
implementations in the same shell.

PMIx and PMI-2 `crun` steps can run in one batch allocation, with independent
rank state, KVS and channels. Do not wrap the application in `mpirun`, Hydra or
PRRTE; scheduler integration for those launchers is outside this feature.

PMI-2 supports static-world initialization/finalization, job ID, KVS Put/Get/Fence,
actual process mapping, node attributes and necessary job attributes. The PMI-2
`PMIX_Ring` extension exchanges neighbor values using Slurm-compatible fields
and a tree scan; its ring rank may differ from the PMI rank. All ranks must
invoke Ring and Fence in the same collective order. PMI-1.1
supports initialization, rank/size and required queries, KVS Put/Get, barrier,
Finalize and Abort. Ranks within a step must use the same PMI protocol; local
initialization checks the node's clients, and the first barrier checks consistency
across nodes. Each rank inherits its own `PMI_FD`. Active nodes exchange fence
data over a TCP/gRPC tree using the cluster's configured addresses and TLS.
PMIx tuning variables do not select the PMI runtime or transport.

PMI-1.1 dynamic Spawn/Connect, cross-job KVS and name services are unsupported;
unimplemented operations receive explicit errors. Initialization, incomplete
requests and collectives have a 60-second default timeout, starting when the
client first contacts the server rather than during prologs or application
startup before PMI initialization. Disconnects, timeouts and Abort trigger
failure propagation and cleanup for the owning step, reported as `Failed`;
explicit user cancellation remains `Cancelled`. Connected `PMI2_Init` is a
single-use operation: repeating it or invoking it after Finalize returns an
initialization error. Singleton initialization refills all output arguments.
The control transport does not determine MPI's data transport; TCP functional
validation does not establish RDMA or physical multinode compatibility.
