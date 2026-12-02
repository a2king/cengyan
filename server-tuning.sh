#!/usr/bin/env bash
set -euo pipefail

# 通用系统层调优脚本
#
# 只处理系统级参数，不区分业务角色。
#
# 只读检查
#   bash server-tuning.sh check
#
# 应用通用基线
#   bash server-tuning.sh apply SERVICE_USER SERVICE_UNIT [THP_MODE]
#
# SERVICE_USER 默认为 root。SERVICE_UNIT 可以为空字符串。
# THP_MODE 可以是 leave、madvise 或 never，脚本不会自动重启服务器。

ACTION="${1:-check}"
SERVICE_USER="${2:-root}"
SERVICE_UNIT="${3:-}"
THP_MODE="${4:-leave}"

die() {
    echo "ERROR: $*" >&2
    exit 1
}

print_value() {
    local key="$1"
    printf '%-42s ' "$key"
    sysctl -n "$key"
}

check_values() {
    echo "=== host ==="
    hostname
    echo "=== tuned ==="
    tuned-adm active 2>/dev/null || true
    echo "=== limits ==="
    printf '%-42s ' "current shell ulimit -n"
    ulimit -n
    systemctl show --no-pager -p DefaultLimitNOFILE 2>/dev/null || true
    echo "=== sysctl ==="
    print_value net.ipv4.ip_local_port_range
    print_value net.core.somaxconn
    print_value net.ipv4.tcp_max_syn_backlog
    print_value net.ipv4.tcp_max_tw_buckets
    print_value net.ipv4.tcp_fin_timeout
    print_value net.core.netdev_max_backlog
    print_value net.core.rmem_max
    print_value net.core.wmem_max
    print_value net.ipv4.tcp_rmem
    print_value net.ipv4.tcp_wmem
    print_value net.ipv4.tcp_keepalive_time
    print_value net.ipv4.tcp_keepalive_intvl
    print_value net.ipv4.tcp_keepalive_probes
    print_value vm.swappiness
    print_value vm.dirty_background_bytes
    print_value vm.dirty_bytes
    print_value vm.max_map_count
    echo "=== transparent huge pages ==="
    cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null || true
    echo "=== sockets ==="
    ss -s
}

if [[ "$ACTION" == "check" ]]; then
    check_values
    exit 0
fi

[[ "$ACTION" == "apply" ]] || die "用法：check 或 apply"
[[ "$EUID" -eq 0 ]] || die "请使用 root 执行"
[[ "$THP_MODE" == "leave" || "$THP_MODE" == "madvise" || "$THP_MODE" == "never" ]] || \
    die "THP_MODE 只能是 leave、madvise 或 never"

BACKUP_DIR="/root/cengyan-tuning-backup-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$BACKUP_DIR"

backup_file() {
    local path="$1"
    if [[ -e "$path" ]]; then
        cp -a "$path" "$BACKUP_DIR/$(basename "$path")"
    fi
}

backup_file /etc/sysctl.d/99-cengyan-tuning.conf
backup_file /etc/security/limits.d/99-cengyan-nofile.conf

cat > /etc/sysctl.d/99-cengyan-tuning.conf <<'EOF'
# Common system baseline for high-concurrency services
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
net.ipv4.tcp_tw_reuse = 2
vm.swappiness = 1
vm.dirty_background_ratio = 0
vm.dirty_ratio = 0
vm.dirty_background_bytes = 536870912
vm.dirty_bytes = 2147483648
vm.dirty_expire_centisecs = 3000
vm.dirty_writeback_centisecs = 500
vm.vfs_cache_pressure = 100
vm.max_map_count = 1048576
EOF

id "$SERVICE_USER" >/dev/null 2>&1 || die "服务账号不存在：$SERVICE_USER"
cat > /etc/security/limits.d/99-cengyan-nofile.conf <<EOF
$SERVICE_USER soft nofile 1048576
$SERVICE_USER hard nofile 1048576
EOF

if [[ -n "$SERVICE_UNIT" ]]; then
    systemctl cat "$SERVICE_UNIT" >/dev/null 2>&1 || die "systemd unit 不存在：$SERVICE_UNIT"
    mkdir -p "/etc/systemd/system/${SERVICE_UNIT}.d"
    backup_file "/etc/systemd/system/${SERVICE_UNIT}.d/override-cengyan-nofile.conf"
    cat > "/etc/systemd/system/${SERVICE_UNIT}.d/override-cengyan-nofile.conf" <<'EOF'
[Service]
LimitNOFILE=1048576
EOF
fi

if [[ "$THP_MODE" != "leave" ]]; then
    command -v grubby >/dev/null 2>&1 || die "系统没有 grubby，无法写入 THP 内核参数"
    grubby --update-kernel=ALL --args="transparent_hugepage=${THP_MODE}"
fi

sysctl --system
if [[ -n "$SERVICE_UNIT" ]]; then
    systemctl daemon-reload
fi

echo "配置已写入"
echo "备份目录：$BACKUP_DIR"
echo "当前 shell 的 ulimit 不会自动变化，新登录会话或重启服务后再检查"
check_values
