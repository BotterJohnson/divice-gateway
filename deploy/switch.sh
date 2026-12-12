#!/usr/bin/env bash
# Switch the three listeners as one release and keep the original PHP files for rollback.
set -Eeuo pipefail
umask 077
base=/opt/szld-go
web=/data/szld
legacy=/opt/szld-swoole/control
php=/www/server/php/71/bin/php
unit=/etc/systemd/system/szld-go@.service
release=$(cd "$(dirname "$0")" && pwd -P)
active=$base/active
files=(application/common/library/GatewayDelivery.php application/common/model/DeviceOrder.php application/api/controller/Index.php application/api/controller/Device.php)
[[ $EUID == 0 && $release == "$base"/releases/* ]]
exec 9>"$base/switch.lock"
flock -n 9 || { echo 'Another switch is running' >&2; exit 1; }
cd "$web"

# Replace one file within its filesystem, preserving its original access permissions.
replace_file() {
    local source=$1 target=$2 tmp
    tmp=$(mktemp "$target.gateway.XXXXXX") || return 1
    cp -p "$source" "$tmp" || return 1
    mv -f "$tmp" "$target"
}

# Check socket ownership, including loopback-only access to the relay.
listening() {
    local name=$1 port=$2 pid
    pid=$(systemctl show "szld-go@$name.service" -p MainPID | cut -d= -f2)
    [[ $pid =~ ^[1-9][0-9]*$ ]] || return 1
    ss -lntup | awk -v port="$port" -v pid="$pid" '
        $5 ~ (":" port "$") {
            if (port == 7519 && $5 != "127.0.0.1:7519") bad=1
            if (index($0,"pid=" pid ",")) found=1
        }
        END {exit !(found && !bad)}'
}

# Wait for each process to own all its listeners before enabling the next sender.
start_service() {
    local name=$1 attempt port ready
    shift
    systemctl start "szld-go@$name.service"
    for attempt in {1..20}; do
        ready=1
        for port in "$@"; do
            listening "$name" "$port" || ready=0
        done
        if ((ready)); then return 0; fi
        sleep 1
    done
    journalctl -u "szld-go@$name.service" -n 12 --no-pager
    return 1
}

# Restore the exact saved PHP files and let the original controller verify ownership.
restore() {
    local file
    [[ $(readlink "$active") == "$release" ]] || return 1
    if [[ -f "$unit" ]]; then
        cmp -s "$unit" "$release/szld-go@.service" || return 1
        systemctl stop szld-go@swooleyun.service || return 1
        systemctl stop szld-go@gateway.service szld-go@redisyun.service || return 1
    fi
    for file in "${files[@]:1}" "${files[0]}"; do
        if [[ -f "$release/original/$file" ]]; then
            replace_file "$release/original/$file" "$web/$file" || return 1
        elif [[ "$file" == application/common/library/GatewayDelivery.php && -f "$web/$file" ]]; then
            cmp -s "$web/$file" "$release/$file" || return 1
            rm -- "$web/$file" || return 1
        fi
    done
    local reload_ok=1
    /etc/init.d/php-fpm-71 reload || reload_ok=0
    "$legacy" start 9>&- || return 1
    "$legacy" verify || return 1
    ((reload_ok)) || return 1
    if [[ -f "$unit" ]]; then
        rm -- "$unit" || return 1
        systemctl daemon-reload || return 1
    fi
    unlink "$active" || return 1
    echo 'Original PHP services restored and verified'
}

# A failed deployment must keep the snapshot available if recovery itself fails.
recover() {
    trap - EXIT INT TERM HUP
    echo 'Switch failed, restoring PHP' >&2
    restore || echo "Recovery incomplete. Retry bash $release/switch.sh rollback" >&2
    exit 1
}

if [[ ${1:-} == rollback ]]; then
    if [[ ! -L "$active" ]]; then "$legacy" verify; exit; fi
    [[ $(readlink "$active") == "$release" ]]
    timeout 8 "$php" "$release/prepare.php" drain || echo 'Outstanding jobs need reconciliation after rollback' >&2
    restore
    exit
fi

[[ ${1:-} == deploy || ${1:-} == check ]]
[[ ! -e "$active" && ! -L "$active" && ! -e "$unit" && ! -L "$unit" ]] || {
    echo 'An installation exists. Roll back before switching again.' >&2; exit 1;
}
"$legacy" verify
for tool in systemctl ss curl timeout; do command -v "$tool" >/dev/null; done
[[ -x /etc/init.d/php-fpm-71 ]]
if ss -lntup | awk '$5 ~ /:7519$/ {found=1} END {exit !found}'; then
    echo 'UDP 7519 already in use' >&2; exit 1
fi
[[ ! -e "${files[0]}" ]]
sha256sum -c "$release/legacy.sha256"
for file in "${files[@]}"; do "$php" -l "$release/$file"; done
for name in redisyun gateway swooleyun; do
    chmod 0755 "$release/$name"
done
"$php" "$release/prepare.php" check
if [[ $1 == check ]]; then echo 'Preflight passed'; exit; fi
"$php" "$release/prepare.php" environment >"$release/runtime.env"
chmod 0600 "$release/runtime.env"
"$php" "$release/prepare.php" schema
for file in "${files[@]:1}"; do
    mkdir -p "$release/original/$(dirname "$file")"
    cp -p "$file" "$release/original/$file"
done
chmod 0700 "$release/original"
(cd "$release/original" && sha256sum -c "$release/legacy.sha256")
chmod 0711 "$base" "$base/releases" "$release"
for name in redisyun message swooleyun; do
    install -d -o nobody -g nobody -m 0750 "$release/internal/$name/log"
done
chmod 0711 "$release/internal" "$release/internal/"{redisyun,message,swooleyun}
ln -s "$release" "$active"
trap recover EXIT
trap 'exit 1' INT TERM HUP
install -m 0644 "$release/szld-go@.service" "$unit"
systemctl daemon-reload
"$legacy" stop 9>&-
for file in "${files[@]}"; do
    chmod 0644 "$release/$file"
    replace_file "$release/$file" "$web/$file"
done
/etc/init.d/php-fpm-71 reload
start_service redisyun 7518 7519
start_service gateway 9999 19999
start_service swooleyun 8082
curl -fsS --max-time 3 http://127.0.0.1:8082/healthz | grep -q '"status":"ok"'
listening redisyun 7518
listening redisyun 7519
listening gateway 9999
listening gateway 19999
trap - EXIT INT TERM HUP
echo "Go services verified. Rollback: bash $active/switch.sh rollback"
