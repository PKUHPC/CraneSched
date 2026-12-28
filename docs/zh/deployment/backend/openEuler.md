# openEuler 24.03 LTS SP3 编译与部署指南

本文以 **openEuler 24.03 LTS SP3** 的 `x86_64` 和 `aarch64`（如鲲鹏）为例，在本机编译鹤思后端，生成 RPM，再部署到使用 **cgroup v2** 的计算节点。首次验证可以在一台测试机上同时安装控制端、计算端和客户端。

**主体用 GCC/G++ 14 编译。** 是否还需要 Clang，取决于是否要隔离设备，而不是 CPU 架构。

| 使用场景 | `CRANE_ENABLE_CGROUP_V2` | `CRANE_ENABLE_BPF` | 编译器 |
| --- | --- | --- | --- |
| CPU、内存资源限制，不隔离设备 | `ON` | `OFF` | GCC/G++ ≥ 14 |
| 通过 eBPF 隔离 GPU、NPU 等设备 | `ON` | `ON` | GCC/G++ ≥ 14，另用 Clang ≥ 19 编译 BPF 程序 |

**只构建 RPM 时，完成第 1、2 节即可。** 构建机不需要预装编译器，也不需要连接集群、切换 cgroup 层级或安装加速卡。已有 RPM 的部署节点从第 3 节开始，无需安装构建工具链。

使用 Bash 和可访问本发行版软件源的 `dnf`。系统变更使用 `sudo`，编译使用普通用户。其他 openEuler 版本请使用本发行版对应的软件包，不要跨版本混装 RPM。

## 1. 安装构建工具和依赖

以下操作仅在构建机执行。包名来自 openEuler 24.03 LTS SP3 的 everything 仓库（[x86_64](https://repo.openeuler.org/openEuler-24.03-LTS-SP3/everything/x86_64/Packages/)、[aarch64](https://repo.openeuler.org/openEuler-24.03-LTS-SP3/everything/aarch64/Packages/)）。

在同一 Bash 终端中执行第 1、2 节。默认构建设备隔离版本；仅需 CPU、内存限制时，将下面的 `BPF=ON` 改为 `BPF=OFF`。这个选项同时决定安装哪些包和启用哪些编译选项。即使已有旧版 GCC 或 Clang，也直接执行安装命令，不必先卸载或替换系统编译器。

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

如果 `dnf` 报 `No match for argument`，用 `dnf repolist --all` 查看软件源。若匹配本机版本和架构的 everything 源已配置但未启用，可将上面的 `sudo dnf install` 改为 `sudo dnf --enablerepo=everything install` 后重试（按实际仓库 ID 替换 `everything`）。若没有该源，请先配置对应的官方源或内部镜像。

即使不运行容器作业，构建也需要 `shadow-subid-devel`。本例保留默认的 [PMIx](../configuration/pmix.md) 支持；不需要时可省略 `pmix-devel`，并在第 2 节配置时添加 `-DCRANE_ENABLE_PMIX=OFF`。

### 1.1 启用并验证刚安装的工具链

安装成功后，在当前终端启用 GCC 14。显式指定编译器路径，避免沿用旧的 `CC`、`CXX` 或系统默认的 `clang`。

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

确认 GCC 和 G++ 均为 14 或更高版本，`libstdc++.a` 返回存在的完整路径，CMake ≥ 3.24，Ninja 和 CPack 均能输出版本。`BPF=ON` 时还应看到 Clang ≥ 19 和 `BPF target OK`。如果更换终端，请重新设置 `BPF` 并执行本小节。

## 2. 构建后端并生成 RPM

构建机需能下载第三方依赖。已有源码时直接进入仓库根目录，跳过克隆。多种架构分别在相应架构的构建机上使用同一提交构建，尽量与部署节点保持相同系统版本。

```bash
git clone https://github.com/PKUHPC/CraneSched.git
cd CraneSched
git rev-parse HEAD
```

沿用第 1 节设置的 `BPF`、`CC` 和 `CXX`。两种构建使用独立目录；如果更换主编译器，也请使用新的构建目录。关闭本机 CPU 优化，便于同架构不同型号间分发。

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

配置成功后核对缓存，再编译和打包。示例使用 4 个并行任务，内存不足时可降低并行度。

```bash
grep -E '^(CMAKE_(C|CXX)_COMPILER|CLANG_EXECUTABLE|CRANE_ENABLE_(CGROUP_V2|BPF|PMIX)):' "$BUILD/CMakeCache.txt"
cmake --build "$BUILD" --parallel 4 && (cd "$BUILD" && cpack -G RPM)
ls -lh "$BUILD"/*.rpm
```

预期生成 `*-cranectld.rpm` 和 `*-craned.rpm`。启用 eBPF 时，还应检查构建产物和计算端 RPM 中的对象文件：

```bash
if [[ "$BPF" == ON ]]; then
    ls -lh "$BUILD/src/Misc/BPF/cgroup_dev_bpf.o"
    rpm -qpl "$BUILD"/*-craned.rpm | grep '/usr/local/lib64/bpf/cgroup_dev_bpf.o$'
fi
```

## 3. 检查节点环境

在各节点检查系统版本、架构、主机名和时间同步状态：

```bash
cat /etc/openEuler-release
uname -m; uname -r
hostname -s
timedatectl status
```

多节点部署时，确认节点间主机名可解析、时间同步、作业用户的 UID/GID 一致。按实际配置仅向集群内需要通信的节点开放端口：默认控制端为 TCP 10011、10013，计算端为 TCP 10010。无需关闭防火墙或 SELinux。

### 3.1 确认计算节点使用统一的 cgroup v2 层级

```bash
stat -fc %T /sys/fs/cgroup
findmnt -t cgroup,cgroup2
cat /sys/fs/cgroup/cgroup.controllers
cat /sys/fs/cgroup/cgroup.subtree_control
```

预期 `/sys/fs/cgroup` 为 `cgroup2fs`，没有并存的 v1 挂载。检查 `cgroup.controllers` 是否包含 `cpu`、`cpuset`、`memory` 等所需控制器。`cgroup.subtree_control` 表示已向子组启用的控制器，两者不必完全相同。打开 CMake 选项不会切换宿主机层级。

!!! warning "仅非统一层级的计算节点需要切换"
    先排空作业，确认容器运行时等服务兼容 v2，并记录原引导参数和回退方式。以下示例仅适用于使用 `grubby` 管理默认启动项的机器。若已有冲突参数或使用其他引导方式，请先按现场引导配置处理，不要直接追加参数。

```bash
sudo dnf install -y grubby
sudo grubby --info=DEFAULT
cat /proc/cmdline
```

确认需要切换后，在维护窗口修改默认启动项并重启：

```bash
sudo grubby --update-kernel=DEFAULT --args="systemd.unified_cgroup_hierarchy=1"
sudo reboot
```

重启后重新执行本节检查。若需回退，恢复该启动项原有参数并重启。

### 3.2 仅设备隔离：检查每个计算节点的内核

```bash
test -s /sys/kernel/btf/vmlinux && echo 'BTF OK'
findmnt -n -o FSTYPE --mountpoint /sys/fs/bpf
```

预期分别输出 `BTF OK` 和 `bpf`。BPF 程序使用 CO-RE，缺少内核 BTF 时需要准备支持 BTF 和 cgroup BPF 的内核。若 `/sys/fs/bpf` 尚未挂载，可用 `sudo mount -t bpf bpf /sys/fs/bpf` 临时挂载，并确保重启后在 `craned` 启动前自动挂载。详见 [eBPF 指南](eBPF.md)。

## 4. 安装、配置并启动服务

### 4.1 按角色安装 RPM

按[多节点部署指南](../configuration/multi-node.md)分发同一构建的 RPM。在目标节点存放本次 RPM 的目录下按角色执行；单机测试执行两条命令。使用 `dnf` 解析运行时依赖，不要使用 `--nodeps`。

```bash
# Controller
sudo dnf install -y ./CraneSched-*-cranectld.rpm
# Compute node
sudo dnf install -y ./CraneSched-*-craned.rpm
```

安装脚本从 `.sample` 初始化缺失的配置文件，不会替换已有配置。启用 eBPF 时，计算节点的 RPM 已安装 `/usr/local/lib64/bpf/cgroup_dev_bpf.o`，无需再手动复制。

### 4.2 配置数据库与节点

1. **仅控制节点**：按[数据库指南](../configuration/database.md)准备可访问的 MongoDB **副本集**（单实例也需要），确认已有主节点。编辑 `/etc/crane/database.yaml`，设置实际的 `DbHost`、`DbPort`、`DbReplSetName`、`DbName`、`DbUser` 和 `DbPassword`，不要使用示例密码。文件属主为 `crane:crane`，权限为 `0600`，不要分发给计算节点。
2. **所有节点**：按[集群配置指南](../configuration/config.md)修改 `/etc/crane/config.yaml`。下例的控制节点为 `ctrl01`，计算节点为 `compute01`。请**替换模板中的对应字段和完整的节点、分区列表**，不要在文件末尾重复追加。单机测试时将两台主机名均替换为本机可解析的主机名，资源量不可超过可用资源。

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

先使用不含 `gres` 的配置验证普通作业。将同一份 `config.yaml` 分发给控制、计算和登录节点。按[前端部署指南](../frontend/frontend.md)在提交节点安装同版本的 `cranesched-client`；后端 RPM 不包含 `cinfo`、`cbatch` 和 `cacct`。

### 4.3 先启动控制端，再启动计算端

在控制节点执行，确认状态为 `active` 后再继续：

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now cranectld
systemctl is-active cranectld
```

在每个计算节点执行，预期为 `active` 和 `Delegate=yes`：

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now craned
systemctl is-active craned
systemctl show craned -p Delegate
```

## 5. 提交作业验证部署

在提交节点使用已通过 [cacctmgr](../../command/cacctmgr.md) 授权访问 `CPU` 分区的用户，在提交和计算节点均可写的同一路径下执行：

```bash
cinfo
cbatch -p CPU -o 'oe-check-%j.out' --wrap 'hostname && cat /proc/self/cgroup'
```

确认空闲计算节点显示为 `IDLE`。记录 `cbatch` 返回的作业 ID，完成后用实际值替换下面的 `123`：

```bash
JOB_ID=123
cacct -j "$JOB_ID"
cat "oe-check-${JOB_ID}.out"
```

预期作业成功完成，输出包含计算节点主机名和 `0::/` 开头的作业 cgroup 路径。若目录未共享，在作业实际运行的计算节点读取输出。

**设备隔离验收**：普通作业成功不代表 eBPF 隔离生效。在空闲测试节点上按[集群配置指南](../configuration/config.md)添加与实际设备文件匹配的 `gres`，同步配置并重启相关服务。分别提交不申请设备和只申请一张卡的作业（例如资源名为 `gpu` 时用 `--gres gpu:1`）。用厂商工具或测试程序确认申请到的卡可用，未分配的受管设备不能打开；不能只检查可见设备环境变量。

## 6. 常见问题

| 现象 | 排查步骤 |
| --- | --- |
| CMake 仍检测到旧 GCC 或 Clang | 重新启用 GCC 工具链，检查 `"$CXX" -dumpfullversion`、`/usr/bin/clang-19 --version`，更换构建目录后重新配置。 |
| 找不到 `Subid` 或 `PMIx` | 用 `rpm -ql shadow-subid-devel` 检查 `shadow/subid.h` 和 `libsubid.so`；确认安装了 `pmix-devel` 或显式关闭 PMIx。 |
| 控制端启动失败 | 查看 `sudo journalctl -u cranectld -b -n 100 --no-pager`，检查数据库配置权限、副本集主节点和认证。 |
| 节点未注册或作业创建失败 | 查看 `sudo journalctl -u craned -b -n 100 --no-pager`，检查主机名、配置一致性、端口、cgroup 层级和控制器。 |
| 加载 BPF 失败 | 核对计算节点上的对象文件、BTF、bpffs 和内核支持。升级前先阅读 [eBPF 运行时升级说明](eBPF.md)，不要在有作业运行时删除已固定的 BPF 对象。 |
