# 三台服务器系统参数调优报告

采集日期为 2026-11-22，采集对象为 10.64.154.34、10.64.154.15 和 10.64.154.37。采集过程只读，没有修改服务器配置。

## 当前硬件和系统

| 地址 | 主机名 | CPU | 内存 | 磁盘 | 系统 |
|---|---|---|---|---|---|
| 10.64.154.34 | graph-01 | AMD EPYC 9K65，32 vCPU，16 核 32 线程 | 64 GiB | 系统盘 50 GiB XFS，数据盘 500 GiB ext4 挂载到 `/mnt` | Rocky Linux 10.2，内核 6.12.0 |
| 10.64.154.15 | graph-02 | AMD EPYC 9K65，32 vCPU，16 核 32 线程 | 64 GiB | 系统盘 50 GiB XFS，数据盘 500 GiB ext4 挂载到 `/mnt` | Rocky Linux 10.2，内核 6.12.0 |
| 10.64.154.37 | graph-03 | AMD EPYC 9K65，32 vCPU，16 核 32 线程 | 64 GiB | 系统盘 50 GiB XFS，数据盘 500 GiB ext4 挂载到 `/mnt` | Rocky Linux 10.2，内核 6.12.0 |

三台都是 KVM 虚拟机，单 NUMA 节点，当前 tuned 配置为 `virtual-guest`。三台均没有配置 swap，`/mnt` 当前使用率约 1%。节点之间 ICMP 平均延迟约 0.09 到 0.12 ms，未发现丢包。

## 当前参数判断

| 项目 | 当前值 | 判断 |
|---|---:|---|
| 登录 shell `ulimit -n` | 1024 | 偏低。通过 shell 启动的业务进程可能在高并发时先撞到这个限制 |
| systemd 默认 `LimitNOFILE` | 524288 | 已经较高，但业务服务仍应在自己的 unit 中显式设置 |
| `fs.file-max` | 9223372036854775807 | 全局文件句柄上限不是瓶颈 |
| `fs.nr_open` | 1073741816 | 内核允许的单进程上限充足 |
| 当前已分配文件句柄 | 约 1440 到 1632 | 当前负载下非常低 |
| IPv4 临时端口范围 | 32768-60999 | 只有 28232 个临时源端口，高连接创建量时可扩大 |
| `somaxconn`、`tcp_max_syn_backlog` | 4096、4096 | 中等并发可用，突发连接场景可以提高 |
| `tcp_max_tw_buckets` | 4096 | 对高连接 churn 偏小 |
| `tcp_fin_timeout` | 60 秒 | 连接频繁建立和关闭时回收较慢 |
| `tcp_tw_reuse` | 2 | Linux 6.12 的现代默认语义，建议保留 |
| `rmem_max`、`wmem_max` | 212992 字节 | 对高带宽跨节点传输偏小 |
| TCP 自动调节上限 | 6 MiB 接收，4 MiB 发送 | 可提高到 16 MiB 级别 |
| `vm.swappiness` | 30 | 当前没有 swap，建议降到 1 |
| 脏页比例 | background 10，throttle 30 | 64 GiB 内存下可能积累较大的脏页批次 |
| 透明大页 | `always` | 通用数据库服务建议改为 `madvise`，需要按应用确认 |
| TCP 拥塞控制 | cubic | 可用算法只有 reno 和 cubic，保留 cubic |
| 磁盘调度器 | mq-deadline | 底层磁盘速度未知，先保留 |

采集时三台机器只看到 SSH 22 端口和 Cockpit 9090 端口，没有看到业务进程或业务监听端口。当前 CPU、内存、网络连接和文件句柄都没有压力，所以这份判断反映的是系统基线，业务参数仍需要在真实负载下复核。

## 方案一，存储和计算共用一台服务器

适合每台节点同时运行计算服务、索引或图数据服务以及本地数据盘的情况。建议先保持 `virtual-guest`，只有在 CPU 持续饱和后再压测 `throughput-performance`。

### 资源边界

- 单节点给业务进程设置 48 到 52 GiB 的内存上限，至少保留 8 到 12 GiB 给页缓存和系统。
- 不建议一开始做 CPU 固定绑核。当前只有一个 NUMA 节点，先使用调度器，压测后再决定是否为存储线程保留 CPU。
- `/mnt` 仅用于数据库或索引文件时，可以评估 `noatime`。保留 ext4 的 `data=ordered` 和磁盘写屏障。

### sysctl 建议

保存为 `/etc/sysctl.d/99-service-colocated.conf`。

```conf
net.ipv4.ip_local_port_range = 10240 65535
net.core.somaxconn = 8192
net.ipv4.tcp_max_syn_backlog = 8192
net.ipv4.tcp_max_tw_buckets = 131072
net.ipv4.tcp_fin_timeout = 30
net.core.netdev_max_backlog = 4096
net.core.rmem_max = 16777216
net.core.wmem_max = 16777216
net.ipv4.tcp_rmem = 4096 262144 16777216
net.ipv4.tcp_wmem = 4096 262144 16777216
net.ipv4.tcp_keepalive_time = 600
net.ipv4.tcp_keepalive_intvl = 30
net.ipv4.tcp_keepalive_probes = 5
vm.swappiness = 1
vm.dirty_background_bytes = 536870912
vm.dirty_bytes = 2147483648
vm.dirty_expire_centisecs = 3000
vm.dirty_writeback_centisecs = 500
vm.max_map_count = 1048576
```

`tcp_tw_reuse` 保持当前值 2。`vm.dirty_background_bytes` 和 `vm.dirty_bytes` 使用绝对值后，原来的 dirty ratio 不再作为主要控制项。

网络缓冲区和 backlog 参数是上限，业务程序还需要在自身的监听队列和 socket 缓冲设置中使用这些上限。

### 文件句柄

为实际运行服务的账号建立 `/etc/security/limits.d/99-service-nofile.conf`，把 `<service-user>` 替换成真实账号。

```conf
<service-user> soft nofile 1048576
<service-user> hard nofile 1048576
```

如果服务由 systemd 管理，在服务的 drop-in 中加入以下内容。服务名需要替换成实际 unit 名称。

```ini
[Service]
LimitNOFILE=1048576
```

### 透明大页

通用基线建议使用 `transparent_hugepage=madvise`，需要重启后生效。若业务厂商明确要求关闭透明大页，再改为 `transparent_hugepage=never`。

## 方案二，计算和存储分开

可以将任意两台设为计算节点，剩余一台设为存储节点。三台硬件相同，角色差异主要体现在内存页缓存、脏页阈值和网络缓冲区。

### 计算节点

- 单节点给计算服务设置 50 到 56 GiB 内存上限，余量给系统和网络缓冲。
- 可以在压测确认后将 tuned 切换到 `throughput-performance`。
- 使用与共用模式相同的文件句柄设置。

```conf
net.ipv4.ip_local_port_range = 10240 65535
net.core.somaxconn = 16384
net.ipv4.tcp_max_syn_backlog = 16384
net.ipv4.tcp_max_tw_buckets = 262144
net.ipv4.tcp_fin_timeout = 30
net.core.netdev_max_backlog = 8192
net.core.rmem_max = 33554432
net.core.wmem_max = 33554432
net.ipv4.tcp_rmem = 4096 524288 33554432
net.ipv4.tcp_wmem = 4096 524288 33554432
net.ipv4.tcp_keepalive_time = 600
net.ipv4.tcp_keepalive_intvl = 30
net.ipv4.tcp_keepalive_probes = 5
vm.swappiness = 1
vm.max_map_count = 1048576
```

### 存储节点

- 存储服务自身预留 8 到 16 GiB，剩余内存留给页缓存。
- 脏页阈值可以比共用模式更大，以减少连续写入时的频繁小批量刷盘。
- `/mnt` 只放数据文件时可以评估 `noatime`。当前磁盘报告为 `ROTA=1` 且链路速度未报告，先保持 `mq-deadline`。只有确认底层是 SSD 或 NVMe，并完成 fio 压测后再评估 `none`。
- 如果内部网络达到 40 GbE 以上，再测试 tuned 的 `network-throughput`。当前网卡速度由虚拟化平台隐藏，不能仅凭系统信息判断。

```conf
net.ipv4.ip_local_port_range = 10240 65535
net.core.somaxconn = 16384
net.ipv4.tcp_max_syn_backlog = 16384
net.ipv4.tcp_max_tw_buckets = 262144
net.ipv4.tcp_fin_timeout = 30
net.core.netdev_max_backlog = 8192
net.core.rmem_max = 33554432
net.core.wmem_max = 33554432
net.ipv4.tcp_rmem = 4096 524288 33554432
net.ipv4.tcp_wmem = 4096 524288 33554432
net.ipv4.tcp_keepalive_time = 600
net.ipv4.tcp_keepalive_intvl = 30
net.ipv4.tcp_keepalive_probes = 5
vm.swappiness = 1
vm.dirty_background_bytes = 1073741824
vm.dirty_bytes = 4294967296
vm.dirty_expire_centisecs = 3000
vm.dirty_writeback_centisecs = 500
vm.vfs_cache_pressure = 50
vm.max_map_count = 1048576
```

## 变更顺序和验收

1. 先只在一台节点建立配置并保存当前值。
2. 执行 `sysctl --system`，确认没有报错。
3. 重启业务服务后检查 `systemctl show <service> -p LimitNOFILE` 和 `/proc/<pid>/limits`。
4. 观察 `ss -s`、`ss -ant state time-wait`、`/proc/net/sockstat`、磁盘延迟和业务 P99。
5. 单节点稳定后再滚动应用到另外两台。

## 自动执行脚本

工作区中的 `server-tuning.sh` 是单一的通用系统基线，不区分业务角色。脚本会先备份配置，再写入 sysctl、文件句柄和可选的 systemd drop-in。脚本不会自动重启服务器。

先检查单台服务器。

```powershell
$Key = 'D:\workspace\ssh\ys_local_pc_rsa'
$Script = 'D:\workspace\ai_coding\cengyan\server-tuning.sh'
Get-Content -LiteralPath $Script -Raw |
    ssh -i $Key root@10.64.154.34 "bash -s -- check"
```

应用到三台服务器。`SERVICE_UNIT` 替换成实际业务 unit，未知时传空字符串。`SERVICE_USER` 应替换成实际运行账号。

```powershell
$Key = 'D:\workspace\ssh\ys_local_pc_rsa'
$Script = 'D:\workspace\ai_coding\cengyan\server-tuning.sh'
$Nodes = @('10.64.154.34','10.64.154.15','10.64.154.37')
$ServiceUser = 'root'
$ServiceUnit = ''
$ThpMode = 'madvise'

foreach ($Node in $Nodes) {
    Get-Content -LiteralPath $Script -Raw |
        ssh -i $Key -o BatchMode=yes -o StrictHostKeyChecking=no root@$Node "bash -s -- apply $ServiceUser '$ServiceUnit' $ThpMode"
}
```

本次没有直接修改服务器。实际服务名称和运行账号尚未从进程列表中确认，文件句柄 drop-in 中的服务名需要按实际部署替换。`server-tuning.sh` 采用一套通用系统基线，不再按存储和计算角色区分。
