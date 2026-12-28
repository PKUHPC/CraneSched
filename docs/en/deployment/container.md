# Container Feature Deployment

This guide explains how to enable and configure the container feature in CraneSched clusters, allowing users to run containerized jobs through the CRI (Container Runtime Interface).

## Environment Preparation

### Container Runtime

CraneSched interacts with container runtimes via the CRI interface. **containerd** is the primary supported runtime; **CRI-O** is available as secondary/experimental support.

!!! warning "Host Cgroup, Runtime Version, and Cgroup Driver Requirements"
    - **Host cgroup**: **cgroup v2 (unified hierarchy) only**. Container jobs are not supported on cgroup v1 or hybrid hosts, and `craned` refuses to start when `Container.Enabled = true` on a non-v2 host.
    - **CRI API and cgroup driver**: The container runtime must support **CRI v1 API** and report the **`cgroupfs`** cgroup driver via CRI `RuntimeConfig` (`SystemdCgroup = false` in containerd; `cgroup_manager = "cgroupfs"` and `conmon_cgroup = "pod"` in CRI-O) so containers run under CraneSched job cgroups (`/crane/`).
    - **Runtime versions**: **containerd >= 2.0.0** is required (**2.3 LTS** or a newer LTS series recommended; 1.7 is EOL and unsupported). Experimental **CRI-O** support requires **>= 1.30.0** (1.32+ recommended). Other CRI runtimes are rejected at startup.

#### Install Container Runtime

=== "containerd (Recommended)"

    We recommend referring to the [containerd official installation guide](https://github.com/containerd/containerd/blob/main/docs/getting-started.md) for the latest steps (install containerd **2.3 LTS** or a newer LTS series, minimum **2.0.0**).

    Some Linux distributions can install containerd via package managers, but the versions may be older. The following commands are for reference only:

    ```bash
    # Rocky Linux 9 / RHEL 9
    dnf install -y containerd
    systemctl enable --now containerd

    # Debian / Ubuntu
    apt install -y containerd
    systemctl enable --now containerd
    ```

=== "CRI-O (Experimental)"

    We recommend referring to the [CRI-O official installation guide](https://github.com/cri-o/cri-o/blob/main/install.md) for the latest steps (minimum **1.30.0**, **1.32+** recommended).

    Some Linux distributions can install CRI-O via package managers, but the versions may be older. The following commands are for reference only:

    ```bash
    # Rocky Linux 9 / RHEL 9
    dnf install -y cri-o
    systemctl enable --now crio

    # Debian / Ubuntu
    apt install -y cri-o
    systemctl enable --now crio
    ```

#### Enable CRI Support

Container runtimes expose their interface through UNIX sockets. Most runtimes enable the CRI service by default:

| Runtime | Support Tier | Minimum / Recommended | Default Socket Path |
|:--------|:-------------|:----------------------|:--------------------|
| containerd | Primary (Recommended) | `>= 2.0.0` / `2.3 LTS` (or newer LTS) | `/run/containerd/containerd.sock` |
| CRI-O | Secondary (Experimental) | `>= 1.30.0` / `1.32+` | `/run/crio/crio.sock` |

Use the `crictl` tool to check the CRI interface status:

=== "containerd"

    ```bash
    crictl --runtime-endpoint unix:///run/containerd/containerd.sock version
    ```

=== "CRI-O (Experimental)"

    ```bash
    crictl --runtime-endpoint unix:///run/crio/crio.sock version
    ```

Expected output (containerd example):

```
Version:  0.1.0
RuntimeName:  containerd
RuntimeVersion:  2.3.2
RuntimeApiVersion:  v1
```

If errors occur, enable CRI support according to the runtime configuration documentation.

#### Configure Cgroup Driver

Compute nodes running container jobs must use **host cgroup v2**, and the container runtime must use the **`cgroupfs` driver** so containers run under CraneSched-managed job cgroups (`/crane/`).

When `Container.Enabled = true`, `craned` validates all three prerequisites at startup and refuses to start if any check fails:

1. Host cgroup version must be **cgroup v2** (`CGROUP_V2`).
2. Runtime name and version must be supported (`containerd >= 2.0.0`, or experimental `cri-o >= 1.30.0`).
3. CRI `RuntimeConfig` must be implemented and explicitly report **`CGROUPFS`** (reporting `systemd`, omitting Linux config, or returning `UNIMPLEMENTED` all fail startup).

=== "containerd 2.x"

    Use containerd `config.toml` `version = 3` and ensure `SystemdCgroup = false` in `/etc/containerd/config.toml`:

    ```toml
    version = 3

    [plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.runc.options]
      SystemdCgroup = false
    ```

    Restart `containerd` after updating the configuration.

=== "CRI-O (Experimental)"

    Configure both `cgroup_manager` and `conmon_cgroup` in `/etc/crio/crio.conf.d/10-cgroupfs.conf`:

    ```toml
    [crio.runtime]
    cgroup_manager = "cgroupfs"
    conmon_cgroup = "pod"
    ```

    Restart `crio` after updating the configuration.

#### Enable Remote Connections

CraneSched allows users to connect to their running container jobs from any node in the cluster. Therefore, configure the container runtime to allow remote connections from other nodes in the cluster.

!!! warning
    Enabling remote connections may introduce security risks. Use firewalls and TLS certificates to restrict access.

=== "containerd 2.x"
    Generate the default containerd 2.x (`version = 3`) configuration (if none exists):

    ```bash
    containerd config default
    ```

    Find or update the following section in `/etc/containerd/config.toml` (in containerd 2.x `version = 3`, runtime and CDI settings use `io.containerd.cri.v1.runtime`, while streaming server and TLS settings remain under `io.containerd.grpc.v1.cri`):

    ```toml
    version = 3

    [plugins.'io.containerd.grpc.v1.cri']
      stream_server_address = '0.0.0.0' # Change to an address reachable within the cluster
      enable_tls_streaming = false      # Enable TLS if needed

      # Configure TLS certificate paths as needed
      [plugins.'io.containerd.grpc.v1.cri'.x509_key_pair_streaming]
        tls_cert_file = ''
        tls_key_file = ''
    ```

    After configuration, restart the containerd service.

    Refer to the [containerd configuration guide](https://github.com/containerd/containerd/blob/main/docs/cri/config.md) for more details.

=== "CRI-O (Experimental)"
    This section is TBD.

#### Enable GPU Support

!!! note
    Enable this only when GPU/NPU resources are configured on cluster nodes. This feature depends on the container runtime and vendor plugins.

    Alternatively, you can also use CraneSched's "Container Device Interface" feature to inject various types of devices such as GPU/NPU/RDMA NICs into containers.

=== "NVIDIA GPU"

    Refer to the [NVIDIA Container Toolkit installation guide](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html) to install the NVIDIA Container Toolkit.

    After installation, follow the "Configuring containerd" or "Configuring CRI-O" sections in that document to enable GPU support.

=== "Huawei Ascend NPU"

    Refer to [MindCluster - Containerized Support Feature Guide](https://www.hiascend.com/document/detail/zh/mindcluster/72rc1/clustersched/dlug/dlruntime_ug_002.html) to install the Ascend NPU container runtime plugin.

    After installation, follow the [Using in Containerd Client](https://www.hiascend.com/document/detail/zh/mindcluster/72rc1/clustersched/dlug/dlruntime_ug_006.html) tutorial to enable NPU support.

=== "AMD GPU"

    Refer to the [AMD Container Toolkit installation guide](https://instinct.docs.amd.com/projects/container-toolkit/en/latest/index.html) to install AMD Container Toolkit.

    **Note:** CraneSched container support for AMD GPU is still under testing and evaluation.

### Container Device Interface

In addition to the vendor-specific runtime hooks described above, CraneSched also supports injecting devices into containers via the **Container Device Interface (CDI)** standard. CDI is a vendor-agnostic device injection specification that uses JSON specification files (CDI Specs) to describe devices and the device nodes, mounts, and environment variables required for injection. It is particularly suitable for:

- RDMA/InfiniBand and other non-GPU devices
- Scenarios where one physical device corresponds to multiple device file nodes
- Devices that require additional mounts or environment variables to be injected into containers

The container runtime reads CDI Specs when creating containers and automatically injects devices according to the specification. When submitting container jobs, CraneSched passes the CDI Fully Qualified Device Names of allocated devices to the container runtime via the CRI interface, which then completes the device injection.

#### Enable CDI Support

=== "containerd 2.x"

    Edit `/etc/containerd/config.toml` (`version = 3`) to enable CDI and configure CDI Spec directories:

    ```toml
    version = 3

    [plugins.'io.containerd.cri.v1.runtime']
      enable_cdi = true
      cdi_spec_dirs = ["/etc/cdi", "/var/run/cdi"]
    ```

    After configuration, restart the containerd service:

    ```bash
    systemctl restart containerd
    ```

=== "CRI-O (Experimental)"

    CRI-O enables CDI support by default since v1.23. No additional configuration is needed. CDI Specs are searched in `/etc/cdi` and `/var/run/cdi` by default.

#### Generate CDI Configuration

CDI Spec files are in JSON format and should be placed in the `/etc/cdi/` directory. Different hardware vendors provide different generation tools. For example:

| Device Type | Generation Tool | Reference |
|:-----------|:---------------|:----------|
| NVIDIA GPU | `nvidia-ctk cdi generate` | [NVIDIA CDI Documentation](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/cdi-support.html) |
| RDMA/InfiniBand | `rdma-cdi` or manual creation | [RDMA NIC CDI Generation Tool](https://github.com/Nativu5/rdma-cdi) |

After generating the configuration with the tool, verify with:

```bash
# Inspect the spec file directory
ls /etc/cdi/
```

#### Configure GRES to Use CDI

In the Gres configuration of `/etc/crane/config.yaml`, use the `DeviceCDIRegex` or `DeviceCDIList` fields to specify the CDI Fully Qualified Device Name for each device. CDI names correspond to device files (DeviceFileRegex / DeviceFileList) in order, one-to-one.

??? "Example Configuration"
    ```yaml
    Nodes:
    - name: "node01"
        cpu: 64
        memory: 256G
        gres:
        - name: rdma
            type: cx5vf
            DeviceFileList:
            - /dev/infiniband/uverbs3,/dev/infiniband/rdma_cm
            - /dev/infiniband/uverbs4,/dev/infiniband/rdma_cm
            DeviceCDIList:
            - rdma/mlx5_3=0000:17:00.2
            - rdma/mlx5_4=0000:17:00.3
    ```

For the complete Gres configuration documentation, see [Cluster Configuration - Gres Configuration](./configuration/config.md#gres-configuration).

### Container Network Plugins

CraneSched uses the Container Network Interface (CNI) to provide container network isolation and communication. Install a suitable CNI plugin based on the container runtime you choose.

To flexibly integrate existing CNI plugins, CraneSched provides a set of **Crane CNI tools**, currently including:

- **Meta CNI**: A bridge between CraneSched and other CNI plugins, responsible for passing job information to CNI plugins.
- **DNS CNI (dns-register)**: Registers container FQDN and IP with CoreDNS during container creation, enabling containers within a cluster to access each other by hostname.

In practice, you can choose compatible third-party CNI plugins and combine them with the Crane CNI tools to implement container networking.

The third-party CNI plugins that have passed compatibility testing include: **Calico**. Therefore, we recommend deploying Meta CNI + DNS CNI + Calico following the tutorial below.

#### Crane CNI Tools

In the CraneSched root directory, run `make -C go tool` to build the Crane CNI tools. The build outputs are located in `go/build/tool/`.

Below are the descriptions of each component in the Crane CNI tools:

=== "Meta CNI"
    Crane Meta CNI does not perform network configuration itself. It serves as a bridge between CraneSched and the actual CNI plugins. Meta CNI is the unified entry point for all CNI plugins in CraneSched; other CNI plugins are orchestrated and invoked by Meta CNI. Different clusters and different plugins require different Meta CNI configurations.

    Refer to the [Meta CNI README](https://github.com/PKUHPC/CraneSched/blob/master/go/tool/meta-cni/README.md) for complete configuration instructions and examples.

=== "DNS CNI"
    Crane DNS CNI plugin (dns-register) registers the container's FQDN and IP in etcd during container creation, for CoreDNS to query.

    Before using dns-register, you need to deploy [CoreDNS + etcd plugin](https://coredns.io/plugins/etcd/) and ensure the etcd `path` in the CoreDNS Corefile is set to `/coredns` (the prefix used by dns-register for writing records).

    Refer to the [dns-register README](https://github.com/PKUHPC/CraneSched/blob/master/go/tool/dns-register/README.md) for complete configuration instructions.

#### Example: Calico

!!! warning
    This section is still being improved. More details will be added later.

**[Calico](https://github.com/projectcalico/calico)** is a popular CNI plugin that supports network policy and high-performance networking. CraneSched has completed compatibility testing with Calico.

The following is a Meta CNI + Calico + dns-register + Port Mapping + Bandwidth configuration. Write it to `/etc/cni/net.d/00-crane-calico.conf`. If there is no higher-priority configuration file, it will take effect on the next container startup.

??? "Example configuration"
    Refer to the [example configuration file](https://github.com/PKUHPC/CraneSched/blob/master/etc/cni/00-crane-calico.conf).

    Some fields in this configuration file depend on your actual cluster deployment. Adjust them as needed.

#### Example: RDMA VF Network

For resources such as RDMA VFs that require both device injection and network
interface configuration, **CDI** and **Meta CNI** should be used together:

- CDI injects device nodes such as `uverbs` and `rdma_cm` into the container.
- Meta CNI moves the allocated VF NICs into the container network namespace and
  creates interfaces such as `rdma0` and `rdma1`.

In other words, start with the CDI-related steps in
[`Configure GRES to Use CDI`](./container.md#configure-gres-to-use-cdi) and
configure `DeviceCDIRegex` or `DeviceCDIList`. Then add the
`DeviceCniPipeline` field in `/etc/crane/config.yaml` and provide the
corresponding Meta CNI configuration.

??? "GRES Configuration Example (/etc/crane/config.yaml)"
    The example below extends the `Configure GRES to Use CDI` configuration by
    adding `DeviceCniPipeline: rdma`:

    ```yaml
    Nodes:
      - name: "node01"
        gres:
          - name: rdma
            type: cx5vf
            DeviceCniPipeline: rdma
            DeviceFileList:
              - /dev/infiniband/uverbs3,/dev/infiniband/umad3,/dev/infiniband/rdma_cm
              - /dev/infiniband/uverbs4,/dev/infiniband/umad4,/dev/infiniband/rdma_cm
            DeviceCDIList:
              - rdma/pci-0000-17-00-2=0000:17:00.2
              - rdma/pci-0000-17-00-3=0000:17:00.3
    ```

    The fields have the following roles:

    - `DeviceFileList`: Declares the RDMA device files to inject into the container.
    - `DeviceCDIList`: Provides CDI fully qualified names for those device files.
    - `DeviceCniPipeline`: Declares that these GRES devices also need network configuration through Meta CNI.

    The value of `DeviceCniPipeline` must match the `name` of the corresponding
    network pipeline in the Meta CNI configuration.

??? "Meta CNI Configuration Example"
    For an RDMA VF network example, refer to:
    [etc/cni/00-crane-calico-sriov.conf](https://github.com/PKUHPC/CraneSched/blob/master/etc/cni/00-crane-calico-sriov.conf).

    This example contains two classes of network interfaces:

    - `ethernet`: The container's primary network interface, typically used for regular IP communication.
    - `rdma`: A dedicated RDMA VF network interface, created dynamically according to the number of GRES devices allocated to the job.

    The RDMA-related key points are:

    - `name: rdma`: Must match `DeviceCniPipeline: rdma`.
    - `ifNamePrefix: rdma`: Generates container interface names such as `rdma0` and `rdma1`.
    - `conf.deviceID: "{{.Gres.Device}}"`: Inside the `sriov` delegate's `conf`, a Go `text/template` expression is embedded as a string value. Meta CNI renders it at runtime for each template-pipeline instance, substituting the CDI device identifier allocated to that instance before invoking the `sriov` plugin.

If you only need to inject RDMA device files into the container and do not need
independent RDMA network interfaces inside the container, you do not need to
configure `DeviceCniPipeline`.

### Advanced Features

CraneSched container features include some advanced capabilities that require additional configuration:

- **Fake Root (User Namespace)**: Use user namespaces to provide "fake root" isolation inside containers; this requires **SubID**. If the host kernel does not support `overlayfs` ID Mapped Mounts, enable **`slow_chown`** in containerd. If you need to mount host directories whose underlying filesystem does not support ID Mapped Mounts, install **BindFs**.

#### SubID

!!! note
    CraneSched supports automatic management of SubUID/SubGID ranges ("Managed" mode; see the "Container Configuration" section). If you want to manage SubID yourself, follow the instructions below.

In "Managed" mode, CraneSched manages `/etc/subuid` and `/etc/subgid` according to explicit mapping tables. Each mapping describes a host UID/GID interval `[Id, Id + IdCount)` together with the subordinate range start `SubIdStart` and the per-account slice size `SubIdSize`. UID and GID mappings are configured separately, and ranges within each list must not overlap. Every UID and primary GID that may use user namespaces must be covered, or container startup will fail.

In "Unmanaged" mode, CraneSched only reads SubID information from the system via the `shadow-utils` APIs. Therefore, administrators must ensure that users on all cluster nodes have consistent, non-overlapping SubID ranges. You can manually edit `/etc/subuid` and `/etc/subgid`, or use LDAP for centralized management.

Some systems can obtain SubID information from an LDAP server via sssd. Refer to documentation for FreeIPA, OpenLDAP, and similar solutions for configuration guidance.

To switch SubID management modes or configure the explicit mappings used by Managed mode, see the [Container Configuration](#container-configuration) section below.

#### Containerd OverlayFS (slow_chown)

!!! note
    `slow_chown` and `BindFs` below address two different layers and do not replace each other:

    - **`slow_chown = true`**: Addresses **container image rootfs (`overlayfs`)** when the host kernel does not support ID Mapped Mounts on `overlayfs`.
    - **`BindFs`**: Addresses **mounted host volume directories** (such as NFS or other backing filesystems) that do not support ID Mapped Mounts.

!!! warning
    Enabling `slow_chown = true` causes containerd to fall back to recursively `chown`ing image layers for UID/GID mapping, which adds noticeable startup latency, disk I/O, and storage overhead. **Enable it only on hosts whose kernel does not support `overlayfs` ID Mapped Mounts.**

When running containers with containerd and `--userns` (Fake Root) on a host kernel that does not support `overlayfs` ID Mapped Mounts (upstream Linux added native support in 5.19; for example, RHEL/Rocky Linux 9.3 default `5.14` kernels—check containerd logs on your node to confirm), the containerd 2.x `overlayfs` snapshotter refuses to start the container with:

```text
snapshotter "overlayfs" doesn't support idmap mounts on this host, configure `slow_chown` to allow a slower and expensive fallback
```

In that case, enable `slow_chown` in `/etc/containerd/config.toml` (`version = 3`) on compute nodes:

```toml
version = 3

[plugins.'io.containerd.snapshotter.v1.overlayfs']
  slow_chown = true
```

Restart `containerd` to apply the change:

```bash
systemctl restart containerd
```

#### BindFs

!!! note
    This is required only when running containers with user namespaces (`--userns`, "Fake Root") and the underlying filesystem of the mount directory does not support ID Mapped Mounts.

!!! warning
    Since BindFs is based on FUSE, it may introduce performance overhead. Enable it only when necessary.

[BindFs](https://bindfs.org/) is a FUSE-based filesystem tool that maps real user IDs to container user IDs on filesystems that do not support ID Mapped Mounts. Install it with the following commands:

=== "RHEL/Fedora/CentOS"

    ```bash
    dnf install -y bindfs fuse3
    ```

=== "Debian / Ubuntu"

    ```bash
    apt install -y bindfs fuse3
    ```

After installation, enable BindFs in the [Container Configuration](#container-configuration) section below.

## Deployment Steps

### Modify Configuration File

Edit `/etc/crane/config.yaml` and add the following container configuration:

!!! note
    For the complete container configuration options, see [Container Configuration](#container-configuration).

```yaml
Container:
  Enabled: true
  RuntimeEndpoint: /run/containerd/containerd.sock
  ImageEndpoint: /run/containerd/containerd.sock
  Dns:
    ClusterDomain: "cluster.local"
    Servers: ["127.0.0.1"]
    Searches: []
    Options: []
```

After editing, save and distribute the configuration file to all nodes.

### Restart CraneSched Services

Restart CraneSched services on all nodes to apply the new configuration:

```bash
pdsh -w crane01 "systemctl restart cranectld"
pdsh -w crane[02-04] "systemctl restart craned"
```

### Verify Container Feature

Run a test container on any node that can submit jobs:

```bash
# Submit a simple container job
ccon run -p CPU alpine:latest -- echo "Hello from container"

# Check job status
ccon ps -a
```

## Container Configuration

Configure container-related options in `/etc/crane/config.yaml`. Below is a complete example and field description:

```yaml
Container:
  # Enable container feature
  Enabled: true

  # CRI runtime service socket
  RuntimeEndpoint: /run/containerd/containerd.sock

  # CRI image service socket (usually same as RuntimeEndpoint)
  ImageEndpoint: /run/containerd/containerd.sock

  # Timeout for unary CRI requests, in seconds
  CriRequestTimeout: 120

  # Timeout for pulling images, in seconds (1-3600)
  ImagePullingTimeout: 600

  # DNS configuration
  Dns:
    ClusterDomain: "cluster.local"
    Servers: ["127.0.0.1"]
    Searches: []
    Options: []

  # SubUID/SubGID configuration
  SubId:
    Managed: true
    UidMappings:
      - { Id: 0, IdCount: 2000, SubIdStart: 100000, SubIdSize: 65536 }
    GidMappings:
      - { Id: 0, IdCount: 2000, SubIdStart: 100000, SubIdSize: 65536 }

  # BindFs configuration (optional, for user namespace mapping)
  BindFs:
    Enabled: false
    BindfsBinary: /usr/bin/bindfs
    FusermountBinary: /usr/bin/fusermount3
    MountBaseDir: /mnt/crane
```

### Core Configuration

| Field | Type | Default | Description |
|:-----|:-----|:-------|:-----|
| `Enabled` | bool | `false` | Whether to enable the container feature. Set to `true` to enable |
| `RuntimeEndpoint` | string | - | **Required**. Unix socket path for the CRI runtime service, used for container lifecycle management (create, start, stop, etc.) |
| `ImageEndpoint` | string | Same as `RuntimeEndpoint` | Unix socket path for the CRI image service, used for image pulling and management. Usually the same as `RuntimeEndpoint` |
| `CriRequestTimeout` | integer | `120` | Timeout for unary CRI requests, in seconds. The container event stream uses its own reconnect interval. |
| `ImagePullingTimeout` | integer | `600` | Timeout for the CRI image pulling request, in seconds; range `1-3600`. A task can override it using `ccon run --pull-timeout` (`0` uses this default). |

### DNS Configuration

Container DNS is used to provide domain name resolution services for containers in the cluster. CraneSched generates a unique hostname for each container, and container DNS is required to resolve that hostname in other containers.

| Field | Type | Default | Description |
|:-----|:-----|:-------|:-----|
| `Dns.ClusterDomain` | string | `cluster.local` | Cluster domain. It will be **prepended** as the first search domain in `searches` |
| `Dns.Servers` | string[] | `['127.0.0.1']` | DNS server list (IPv4 only) |
| `Dns.Searches` | string[] | `[]` | Additional search domains |
| `Dns.Options` | string[] | `[]` | DNS options (e.g., `ndots:5`) |

### SubID Configuration

SubID (subordinate user/group IDs) configuration is used for secure container user namespace isolation.

!!! warning
    If `Managed` is enabled, make sure `UidMappings` and `GidMappings` cover every UID and primary GID that may use user namespaces, and that ranges do not overlap. Any uncovered user will fail at container startup. In addition, every mapped subordinate range must stay below the 32-bit unsigned integer limit, or the runtime may enter undefined behavior.

| Field | Type | Default | Description |
|:-----|:-----|:-------|:-----|
| `Managed` | bool | `false` | Whether CraneSched automatically manages SubID ranges.<br>- `true`: automatically validates and fills `/etc/subuid` and `/etc/subgid` from `UidMappings`/`GidMappings`<br>- `false`: managed by the administrator; CraneSched only checks the SubID ranges already present on the system |
| `UidMappings` | object[] | `[]` | Used only when `Managed=true`. Explicit mapping table from host UIDs to SubUID ranges. Must be a non-empty array and must cover every UID that may use user namespaces |
| `GidMappings` | object[] | `[]` | Used only when `Managed=true`. Explicit mapping table from host primary GIDs to SubGID ranges. Must be a non-empty array and must cover every primary GID that may use user namespaces |

Mapping entry fields:

| Field | Type | Default | Description |
|:-----|:-----|:-------|:-----|
| `Id` | int | - | Start of the host UID/GID interval |
| `IdCount` | int | - | Number of host UIDs/GIDs covered from `Id`; must be greater than 0 |
| `SubIdStart` | int | - | SubID start assigned to the first account in this mapping block |
| `SubIdSize` | int | - | Number of consecutive SubIDs reserved per account; must be greater than 0 |

For a matched mapping entry, CraneSched assigns the following range to a UID/GID `target_id`:

`[SubIdStart + (target_id - Id) * SubIdSize, SubIdStart + (target_id - Id + 1) * SubIdSize)`

### BindFs Configuration

BindFs implements user ID mapping mounts from host directories to containers, resolving permission issues under user namespaces.

| Field | Type | Default | Description |
|:-----|:-----|:-------|:-----|
| `Enabled` | bool | `false` | Whether to enable BindFs |
| `BindfsBinary` | string | `bindfs` | Path to the bindfs executable |
| `FusermountBinary` | string | `fusermount3` | Path to the fusermount executable (used to unmount FUSE filesystems) |
| `MountBaseDir` | string | `/mnt/crane` | Base directory for BindFs mount points. Can be an absolute path or relative to `CraneBaseDir` |

!!! note "BindFs UID/GID translation range"
    `bindfs` requires the submitter's backing owner UID/GID and every translated inode UID/GID (`id + offset`) to stay within `[0, 2147483647]` (`INT32_MAX`). CraneSched validates the submitter's UID/effective GID, their mapped container IDs, and the translated UID/GID of the mounted source directory itself before mounting; however, individual files or subdirectories inside a mixed-ownership volume whose translated UID or GID falls outside `[0, 2147483647]` (for example, a `root`-owned child entry under a negative offset) will still return `EIO` from `bindfs` when accessed.

### Pod State Directory and Upgrade Notes

- **Node-local private state directory**: Internal Pod state files (`pod.bin` and `pod.lock`) are stored in per-job directories under `<CraneBaseDir>/craned/pod/<job_id>/` (`0700` parent and per-job directories, `0600` files, owned by the `craned` service account). `craned` creates and secures the `<CraneBaseDir>/craned/pod/` parent directory on startup, and each job's `DAEMON` `csupervisor` exclusively manages creating, writing, and removing its `<job_id>/` directory. Keep `<CraneBaseDir>` (or at minimum `<CraneBaseDir>/craned/pod`) on a **node-local filesystem**—never on a cluster-shared filesystem—because paths are keyed only by `job_id` and multi-node container jobs would collide across nodes. Ensure every ancestor directory of `<CraneBaseDir>/craned/pod` is writable only by the `craned` service account or system administrators.
- **Crash leftovers and `JobId` reuse**: Normal `DAEMON` Pod teardown removes `<CraneBaseDir>/craned/pod/<job_id>/` and its `pod.{bin,lock}` files (if local directory removal fails—for example, on a read-only filesystem—a warning is logged and files may remain without changing an already-completed job's outcome). If `csupervisor` crashes or is `SIGKILL`ed before cleanup, leftover files may remain in `<CraneBaseDir>/craned/pod/<job_id>/` and—if the crash happened after `RunPodSandbox` succeeded—a leftover Pod sandbox may also remain in the container runtime; the node continues operating and handles the abnormal supervisor exit through the existing failure-reporting path, and `craned` does not perform automatic startup sweeps or orphan sandbox removal. Node admission rejects new allocations while an earlier execution of the same `JobId` is still active or cleaning. If the same `JobId` later runs again on that node while a stale sandbox with the same name still exists in the runtime, `RunPodSandbox` can fail (for example with `failed to reserve sandbox name`) until an administrator removes the stale sandbox (for example with `crictl rmp`). Once no conflicting sandbox remains and a new execution passes node admission on that node, its `DAEMON` `csupervisor` verifies directory permissions and atomically replaces any leftover `pod.{bin,lock}` files (already-running containers do not depend on these files).
- **User container logs unchanged**: User-visible container logs remain under `<job.cwd>/<job_id>.out/<step_id>.<node>.log` (owned by the job user, rooted at the Pod job's working directory even when a `COMMON` step is submitted from another directory) and remain readable through `ccon logs`.
- **Upgrading**: Follow the general upgrade policy in [Cluster Configuration](./configuration/config.md#killwait) (wait for existing jobs to finish before upgrading, including all running container jobs), and deploy `craned` and `csupervisor` from the same release (mixed versions are unsupported). There is no fallback reader for legacy `<job.cwd>/<job_id>.out/.<node>.bin` or `.<node>.lock` files from pre-release builds; any leftover dotfiles in user working directories are safely ignored.

## Image Management

CraneSched does not directly manage image storage. The container runtime is responsible for pulling and storing images.

Container images can be obtained from:

- **Public registries**: Docker Hub, GHCR, Quay.io, etc.
- **Private registries**: Enterprise internal registry
- **Local images**: Pre-imported via `ctr` or `crictl`

We recommend deploying an image accelerator or private registry in the cluster to improve pull speed.

## Troubleshooting

Refer to the [Container Troubleshooting Guide](../reference/container/troubleshooting.md) for common issues and solutions.

## Related Documentation

- [Container Feature Overview](../reference/container/index.md): Understand the overall positioning and advantages of the container feature
- [Core Concepts](../reference/container/concepts.md): Understand container jobs, Pods, resource models, and other concepts
- [Quick Start](../reference/container/quickstart.md): Quickly try container job submission
- [Cluster Configuration](./configuration/config.md): Complete configuration file documentation
