# 鹤思部署指南

欢迎阅读鹤思部署文档。本指南将带您了解如何使用鹤思作业调度系统搭建高性能计算集群。

!!! tip "推荐操作系统"
    我们强烈推荐使用 **Rocky Linux 9** 进行生产部署，因为它具有稳定性、长期支持和现代化的系统组件。

## 您将部署的内容

鹤思由三个主要组件组成:

| 组件 | 描述 | 位置 |
|------|------|------|
| **后端** | `cranectld` (Scheduler) + `craned` (Node daemon) | 控制节点和计算节点 |
| **前端** | CLI（`cbatch`、`cqueue` 等）+ 其他服务（`cfored`、`cplugind`）| 按需部署 |
| **数据库** | MongoDB，用于存储作业、账户和使用数据 | 控制节点/存储节点 |

下图展示了鹤思组件在不同节点类型上的典型部署方式（虚线边框表示可选组件）。

!!! tip "可选组件说明"
    - **cplugind**: 仅需在该节点需要插件功能时部署。
    - **cfored**: 仅在需要提交交互式作业（如 `calloc` / `crun`）的节点上部署。

```mermaid
graph TB
    %% === 节点定义 ===
    subgraph 登录节点
        CLIs[命令行工具]
        cfored_login[cfored]
        cplugind_login[cplugind]
    end

    subgraph 控制节点
        cranectld[cranectld]
        cplugind_ctrl[cplugind]
    end

    subgraph 计算节点
        craned[craned]
        cfored_compute[cfored]
        cplugind_compute[cplugind]
    end

    subgraph 存储节点
        mongodb[(MongoDB)]
    end

    %% === 通信关系 ===
    CLIs --> cranectld
    cfored_login --> cranectld
    cfored_login <-->|流式 I/O| craned
    cfored_compute --> cranectld
    cfored_compute <-->|流式 I/O| craned
    cranectld <-->|调度/响应| craned
    cranectld <--> mongodb

    %% 插件连接
    cplugind_ctrl <-.-> cranectld
    cplugind_login <-.-> cranectld
    cplugind_compute <-.-> craned

    %% === 样式定义 ===
    %% 必选组件：深灰实线
    classDef required stroke:#555,stroke-width:2px;

    %% 可选组件：深灰虚线
    classDef optional stroke:#555,stroke-dasharray: 6 6, stroke-width:2px;

    %% 指定可选组件（所有 cplugind）
    class cplugind_login optional;
    class cplugind_ctrl optional;
    class cplugind_compute optional;
    class cfored_compute optional;

    %% 其他均为必选组件
    class CLIs,cfored_login,cranectld,craned,mongodb required;

```

## 快速开始

对于简单的单节点测试环境：

1. 安装后端：按照 [Rocky Linux 9 指南](./backend/Rocky9.md) 
2. 安装前端：按照 [前端部署指南](./frontend/frontend.md)
3. 配置数据库：按照 [数据库配置指南](./configuration/database.md)
4. 配置集群：编辑 `/etc/crane/config.yaml` （参见 [配置指南](./configuration/config.md)）
5. 启动服务：`systemctl start cranectld craned` （以及根据需要启动其他前端服务）

**对于生产环境的多节点集群**，请遵循下面的完整部署流程。

---

## 部署流程

### 步骤 1：构建后端组件

选择您的操作系统并按照相应的指南操作：

<div class="grid cards" markdown>

- :material-flag: **[RHEL 8+ / Fedora 37+](./backend/Rocky9.md)**

    ---
    
    生产环境推荐。包括环境设置、工具链安装和从源码构建。

- :material-flag-outline: **[openEuler 24.03 LTS SP3](./backend/openEuler.md)**

    ---

    在 x86_64 或 aarch64 上构建 RPM，部署 cgroup v2 并验证可选的 eBPF 设备隔离。

- :material-flag-outline: **[Debian 11+ / Ubuntu 20.04+](./backend/Ubuntu.md)**

    ---
    
    支持但不正式推荐。

- :material-alert-circle: **[CentOS 7](./backend/CentOS7.md)**

    ---
    
    遗留支持（已停止维护）。仅用于现有部署。

</div>

所有指南都涵盖系统准备、依赖项和编译。构建完成后：

- **[打包指南](./packaging.md)** - 创建 RPM/DEB 软件包以便于跨节点分发

### 步骤 2：配置数据库

MongoDB 存储作业历史记录、用户账户和资源使用数据。

- **[数据库配置](./configuration/database.md)**

在控制节点上安装 MongoDB，配置身份验证并连接鹤思。

### 步骤 3：配置集群

定义集群拓扑、节点资源和调度策略。

- **[集群配置](./configuration/config.md)**

了解如何编辑 `/etc/crane/config.yaml` 来配置：

- 集群名称和控制节点
- 节点定义（CPU、内存、GPU）
- 分区和调度优先级
- 网络设置和高级选项

### 步骤 4：部署到节点

对于多节点集群，高效地分发二进制文件和配置。

- **[多节点部署](./configuration/multi-node.md)**

使用 SCP、PDSH 或包管理器在集群中部署鹤思。

### 步骤 5：安装前端工具

部署面向用户的工具和服务，用于作业提交和管理。

- **[前端部署](./frontend/frontend.md)**

安装基于 Go 的前端组件：`cbatch`、`cqueue`、`cinfo`、`cacct` 和 daemon 支持服务。

---

## 可选功能

### 插件系统

使用插件扩展鹤思，用于监控、通知等。

- **[插件指南](./frontend/plugins.md)** - 邮件通知、资源监控、能源跟踪

### 资源限制管理

为账户和用户配置 QoS 及分区级别的资源使用上限。

- **[资源限制配置指南](./configuration/partition_resource_limit_guide.md)** - QoS 资源限制与分区资源限制的配置方法

### 访问控制

限制仅授权作业可以通过 SSH 访问计算节点。

- **[PAM 模块](./configuration/pam.md)** - 配置基于 PAM 的访问控制

### 高级设备管理

在使用 cgroup v2 的系统上通过 eBPF 启用 GPU 和设备隔离。

- **[eBPF 支持](./backend/eBPF.md)** - 使用 eBPF 设备控制的 GRES 支持

### 容器功能

在集群中运行容器化作业，支持用户隔离和便携环境。

- **[容器功能部署](./container.md)** - 配置 CRI 运行时，启用容器作业支持

### AI 助手

- **[鹤思 Skill](../ai-assistants/skill.md)** - 用户可安装到自己的 AI 助手中，无需集群部署 Codex
- **[集群共享 Codex](../ai-assistants/shared-codex.md)** - 管理员为共享节点提供开箱即用的 Codex
- **[使用集群共享 Codex](../ai-assistants/shared-codex-user-guide.md)** - 用户启动方法和典型使用案例

---

## 获取帮助

- 查看各个指南的故障排除部分
- 查看 [Rocky 9](./backend/Rocky9.md) 和 [配置](./configuration/config.md) 指南中的配置示例
- 验证服务是否正在运行：`systemctl status cranectld craned`
- 检查日志：`/var/log/crane/` 或 `journalctl -u cranectld`
