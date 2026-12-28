# Build and deploy CraneSched on openEuler 24.03 LTS SP3

This guide covers native builds on **openEuler 24.03 LTS SP3** for `x86_64` and `aarch64` (including Kunpeng). You will build the backend RPMs and deploy them to compute nodes running **cgroup v2**. For a first test, you can install the controller, compute daemon and client on one test machine.

**Use GCC/G++ 14 for the backend.** Whether you also need Clang depends on device isolation, not the CPU architecture.

| Use case | `CRANE_ENABLE_CGROUP_V2` | `CRANE_ENABLE_BPF` | Compilers |
| --- | --- | --- | --- |
| CPU and memory limits without device isolation | `ON` | `OFF` | GCC/G++ ≥ 14 |
| GPU or NPU isolation through eBPF | `ON` | `ON` | GCC/G++ ≥ 14 plus Clang ≥ 19 for the BPF program |

**To build RPMs only, complete sections 1 and 2.** The build host needs no preinstalled compiler, cluster connection, cgroup changes or accelerator hardware. If you already have the RPMs, start at section 3 on the target nodes. They do not need the build toolchain.

Use Bash and `dnf` with access to repositories for your release. Use `sudo` for system changes and an unprivileged account for builds. On other openEuler releases, use the corresponding packages for that release. Do not mix RPMs from different releases.

## 1. Install build tools and dependencies

Run this section on the build host only. Package names refer to the openEuler 24.03 LTS SP3 everything repository ([x86_64](https://repo.openeuler.org/openEuler-24.03-LTS-SP3/everything/x86_64/Packages/), [aarch64](https://repo.openeuler.org/openEuler-24.03-LTS-SP3/everything/aarch64/Packages/)).

Run sections 1 and 2 in the same Bash session. The default build includes device isolation. For CPU and memory limits only, change `BPF=ON` below to `BPF=OFF`. This single setting controls both package installation and the build options. Run the installation command even if older versions of GCC or Clang are present. There is no need to remove or replace the system compiler.

```bash
BPF=ON
bpf_packages=()
if [[ "$BPF" == ON ]]; then
    bpf_packages=(llvm-toolset-19-clang elfutils-libelf-devel kernel-headers)
fi
sudo dnf install -y git curl tar gzip xz make patch python3 perl \
    cmake ninja-build rpm-build pkgconf autoconf automake libtool flex bison \
    gcc-toolset-14-gcc gcc-toolset-14-gcc-c++ gcc-toolset-14-binutils \
    gcc-toolset-14-libstdc++-devel gcc-toolset-14-libstdc++-static \
    openssl-devel libcurl-devel pam-devel zlib-devel libaio-devel \
    systemd-devel shadow-subid-devel pmix-devel "${bpf_packages[@]}"
```

If `dnf` reports `No match for argument`, run `dnf repolist --all`. If the matching everything repository is configured but disabled, replace `sudo dnf install` above with `sudo dnf --enablerepo=everything install` and retry, substituting the actual repository ID for `everything`. If the repository is absent, configure the official repository or an internal mirror for your release and architecture first.

The build requires `shadow-subid-devel` even if you do not run container jobs. This example keeps [PMIx](../configuration/pmix.md) enabled by default. If you do not need it, omit `pmix-devel` and add `-DCRANE_ENABLE_PMIX=OFF` to the CMake configuration in section 2.

### 1.1 Activate and verify the installed toolchain

After installation succeeds, activate GCC 14 in this shell. Explicit compiler paths prevent the build from picking up previous `CC` or `CXX` settings or the system default `clang`.

```bash
export PATH="/usr/bin:/bin:$PATH"
source /opt/openEuler/gcc-toolset-14/enable
export CC=/opt/openEuler/gcc-toolset-14/root/usr/bin/gcc
export CXX=/opt/openEuler/gcc-toolset-14/root/usr/bin/g++
"$CC" -dumpfullversion
"$CXX" -dumpfullversion
"$CXX" -print-file-name=libstdc++.a
cmake --version
ninja --version
cpack --version
if [[ "$BPF" == ON ]]; then
    /usr/bin/clang-19 --version
    printf 'int probe(void) { return 0; }\n' | \
        /usr/bin/clang-19 -target bpf -O2 -g -x c -c -o /dev/null - && echo 'BPF target OK'
fi
```

Verify GCC and G++ ≥ 14, an existing absolute path to `libstdc++.a`, CMake ≥ 3.24, and version output for Ninja and CPack. With `BPF=ON`, also expect Clang ≥ 19 and `BPF target OK`. If you open a new shell, set `BPF` again and repeat this subsection.

## 2. Build the backend and create RPMs

The build host needs access to third-party source archives. If you already have the source, skip cloning and go to the repository root. For multiple architectures, build the same commit separately on each architecture. Match the target OS release where possible.

```bash
git clone https://github.com/PKUHPC/CraneSched.git
cd CraneSched
git rev-parse HEAD
```

Use `BPF`, `CC` and `CXX` from section 1. The two builds use separate directories. Use a fresh directory if you change the main compiler as well. Disabling native CPU optimizations allows distribution across CPU models of the same architecture.

```bash
BUILD="build-oe-$(uname -m)-bpf-${BPF:?Set BPF to ON or OFF in section 1}"
extra=()
if [[ "$BPF" == ON ]]; then
    extra+=(-DCLANG_EXECUTABLE:FILEPATH=/usr/bin/clang-19)
fi
cmake -S . -B "$BUILD" -G Ninja \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/usr \
    -DCMAKE_C_COMPILER="$CC" \
    -DCMAKE_CXX_COMPILER="$CXX" \
    -DCRANE_NATIVE_ARCH_OPT=OFF -DCRANE_ENABLE_CGROUP_V2=ON \
    -DCRANE_ENABLE_BPF="$BPF" "${extra[@]}"
```

After configuration succeeds, check the cache, then build and package. Reduce the four parallel jobs if memory is limited.

```bash
grep -E '^(CMAKE_(C|CXX)_COMPILER|CLANG_EXECUTABLE|CRANE_ENABLE_(CGROUP_V2|BPF|PMIX)):' "$BUILD/CMakeCache.txt"
cmake --build "$BUILD" --parallel 4 && (cd "$BUILD" && cpack -G RPM)
ls -lh "$BUILD"/*.rpm
```

Expect `*-cranectld.rpm` and `*-craned.rpm`. For eBPF builds, also verify the object in the build tree and in the compute RPM:

```bash
if [[ "$BPF" == ON ]]; then
    ls -lh "$BUILD/src/Misc/BPF/cgroup_dev_bpf.o"
    rpm -qpl "$BUILD"/*-craned.rpm | grep '/usr/local/lib64/bpf/cgroup_dev_bpf.o$'
fi
```

## 3. Check the nodes

Check the OS release, architecture, hostname and time synchronization on each node:

```bash
cat /etc/openEuler-release
uname -m; uname -r
hostname -s
timedatectl status
```

In a multi-node cluster, make sure hostnames resolve between nodes, clocks are synchronized and job users have consistent UIDs and GIDs. Restrict firewall rules to the nodes that need access. The default TCP ports are 10011 and 10013 on the controller and 10010 on compute nodes. You do not need to disable the firewall or SELinux.

### 3.1 Verify the unified cgroup v2 hierarchy on compute nodes

```bash
stat -fc %T /sys/fs/cgroup
findmnt -t cgroup,cgroup2
cat /sys/fs/cgroup/cgroup.controllers
cat /sys/fs/cgroup/cgroup.subtree_control
```

Expect `cgroup2fs` at `/sys/fs/cgroup` with no concurrent v1 mounts. Check that `cgroup.controllers` lists the required controllers, including `cpu`, `cpuset` and `memory`. The controllers enabled for children in `cgroup.subtree_control` may be a subset. Enabling a CMake option does not change the host hierarchy.

!!! warning "Only switch compute nodes that are not already in unified mode"
    Drain jobs, check that services such as container runtimes support v2, and record the original boot parameters and rollback procedure. This example applies only to systems where `grubby` manages the default boot entry. Resolve conflicting parameters or follow the procedure for your boot loader before making changes.

```bash
sudo dnf install -y grubby
sudo grubby --info=DEFAULT
cat /proc/cmdline
```

If a switch is necessary, change the default entry and reboot during a maintenance window:

```bash
sudo grubby --update-kernel=DEFAULT --args="systemd.unified_cgroup_hierarchy=1"
sudo reboot
```

Repeat the checks after reboot. To roll back, restore the original parameters for that entry and reboot.

### 3.2 Device isolation only: check the kernel on each compute node

```bash
test -s /sys/kernel/btf/vmlinux && echo 'BTF OK'
findmnt -n -o FSTYPE --mountpoint /sys/fs/bpf
```

Expect `BTF OK` and `bpf`, respectively. The BPF program uses CO-RE. If kernel BTF is missing, provision a kernel with BTF and cgroup BPF support. If `/sys/fs/bpf` is not mounted, use `sudo mount -t bpf bpf /sys/fs/bpf` for a temporary mount and arrange for it to mount automatically before `craned` starts on subsequent boots. See the [eBPF guide](eBPF.md).

## 4. Install, configure and start the services

### 4.1 Install RPMs by role

Distribute RPMs from the same build as described in the [multi-node guide](../configuration/multi-node.md). In the directory containing this release's RPMs on each target, run the command for that role. Run both commands for a single-node test. Let `dnf` resolve runtime dependencies; do not use `--nodeps`.

```bash
# Controller
sudo dnf install -y ./CraneSched-*-cranectld.rpm
# Compute node
sudo dnf install -y ./CraneSched-*-craned.rpm
```

The installation script initializes missing configuration files from `.sample` files and preserves existing configurations. For eBPF builds, the compute RPM already installs `/usr/local/lib64/bpf/cgroup_dev_bpf.o`. No manual copy is necessary.

### 4.2 Configure the database and nodes

1. **Controller only:** Follow the [database guide](../configuration/database.md) to prepare a reachable MongoDB **replica set**, even for a single instance. Verify that it has a primary. Set `DbHost`, `DbPort`, `DbReplSetName`, `DbName`, `DbUser` and `DbPassword` in `/etc/crane/database.yaml`. Replace the sample password. Keep this file on the controller, owned by `crane:crane` with mode `0600`.
2. **All nodes:** Edit `/etc/crane/config.yaml` using the [cluster configuration guide](../configuration/config.md). The example uses `ctrl01` as the controller and `compute01` as the compute node. **Replace the corresponding fields and the entire node and partition lists** in the template. Do not append duplicate keys. For a single-node test, replace both names with the same resolvable local hostname. Do not request more resources than the host provides.

```yaml
ControlMachine: ctrl01
ControlMachineAddr: ctrl01
ClusterName: oe_test
Nodes:
  - name: compute01
    cpu: 2
    memory: 2G
Partitions:
  - name: CPU
    nodes: compute01
DefaultPartition: CPU
```

Test a regular job without `gres` first. Distribute the same `config.yaml` to the controller, compute nodes and login nodes. Follow the [frontend guide](../frontend/frontend.md) to install the matching `cranesched-client` on the submission host. The backend RPMs do not include `cinfo`, `cbatch` or `cacct`.

### 4.3 Start the controller before the compute daemons

Run on the controller and wait for `active` before proceeding:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now cranectld
systemctl is-active cranectld
```

Run on each compute node. Expect `active` and `Delegate=yes`:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now craned
systemctl is-active craned
systemctl show craned -p Delegate
```

## 5. Verify deployment with a batch job

On the submission host, use an account authorized for the `CPU` partition through [cacctmgr](../../command/cacctmgr.md). Choose a working directory writable at the same path on both the submission and compute nodes:

```bash
cinfo
cbatch -p CPU -o 'oe-check-%j.out' --wrap 'hostname && cat /proc/self/cgroup'
```

Check that an idle compute node appears as `IDLE`. Record the job ID returned by `cbatch`. Once the job finishes, replace `123` below with the actual ID:

```bash
JOB_ID=123
cacct -j "$JOB_ID"
cat "oe-check-${JOB_ID}.out"
```

Expect a successful job, the compute hostname and a job cgroup path starting with `0::/`. If the directory is not shared, read the output on the compute node that ran the job.

**Verify device isolation separately.** A successful CPU job does not demonstrate eBPF enforcement. On an idle test node, follow the [cluster configuration guide](../configuration/config.md) to configure `gres` for the actual device files, distribute the configuration and restart the affected services. Submit one job without devices and another requesting one card (for example, `--gres gpu:1` if the resource is named `gpu`). Use a vendor utility or test program to confirm that the assigned card works and that unassigned managed devices cannot be opened. Visibility environment variables alone are not proof of isolation.

## 6. Troubleshooting

| Symptom | What to check |
| --- | --- |
| CMake still reports an old GCC or Clang | Activate the GCC toolchain again, check `"$CXX" -dumpfullversion` and `/usr/bin/clang-19 --version`, and configure in a fresh build directory. |
| Missing `Subid` or `PMIx` | Check `rpm -ql shadow-subid-devel` for `shadow/subid.h` and `libsubid.so`. Install `pmix-devel` or explicitly disable PMIx. |
| Controller fails to start | Run `sudo journalctl -u cranectld -b -n 100 --no-pager`. Check database configuration permissions, replica set primary and authentication. |
| Node fails to register or create jobs | Run `sudo journalctl -u craned -b -n 100 --no-pager`. Check hostnames, configuration consistency, ports, cgroup hierarchy and controllers. |
| BPF loading fails | Check the object file, BTF, bpffs and kernel support on the compute node. Before upgrades, read the [eBPF runtime upgrade notes](eBPF.md). Never remove pinned objects while jobs are running. |
