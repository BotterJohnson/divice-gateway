#!/usr/bin/env bash
# Switch gateway processes independently of the website.
set -Eeuo pipefail
umask 077
base=/opt/szld-go
legacy=/opt/szld-swoole/control
unit=/etc/systemd/system/szld-go@.service
release=$(cd "$(dirname "$0")" && pwd -P)
active=$base/active
[[ $EUID == 0 && $release == "$base"/releases/* ]]
exec 9>"$base/switch.lock"
flock -n 9 || { echo 'Another switch is running' >&2; exit 1; }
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
    local name=$1 attempt port ready limit=20
    # Legacy WebSocket connections may keep 9999 in TIME_WAIT across restarts.
    if [[ $name == gateway ]]; then limit=120; fi
    shift
    systemctl start "szld-go@$name.service" || return 1
    for ((attempt=1; attempt<=limit; attempt++)); do
        ready=1
        for port in "$@"; do
            listening "$name" "$port" || ready=0
        done
        if ((ready)); then return 0; fi
        sleep 1
    done
    echo "Startup failed: $name, expected ports $*" >&2
    systemctl show "szld-go@$name.service" -p Result -p ExecMainStatus -p MainPID >&2 || :
    journalctl -u "szld-go@$name.service" -n 12 --no-pager || :
    if [[ -r /var/log/messages ]]; then
        tail -n 500 /var/log/messages | grep -F -e "szld-go@$name.service" -e 'Failed at step EXEC spawning /opt/szld-go/' | tail -n 10 >&2 || :
    fi
    return 1
}

stop_go() {
    systemctl stop szld-go@swooleyun.service || return 1
    systemctl stop szld-go@gateway.service szld-go@redisyun.service
}

verify_go() {
    listening redisyun 7518 && listening redisyun 7519 &&
    listening gateway 9999 && listening gateway 19999 &&
    listening swooleyun 8082 &&
    curl -fsS --max-time 3 http://127.0.0.1:8082/healthz | grep -q '"status":"ok"'
}

start_go() {
    start_service redisyun 7518 7519 &&
    start_service gateway 9999 19999 &&
    start_service swooleyun 8082 && verify_go
}

# Replace the pointer atomically so systemd always sees a complete release.
activate() {
    ln -s "$1" "$base/.active.$$" && mv -Tf "$base/.active.$$" "$active"
}

restore() {
    [[ $(readlink "$active") == "$release" ]] || return 1
    if [[ -f "$unit" ]]; then
        cmp -s "$unit" "$release/szld-go@.service" || return 1
        stop_go || return 1
    fi
    "$legacy" start 9>&- || return 1
    "$legacy" verify || return 1
    rm -f -- "$unit" || return 1
    systemctl daemon-reload || return 1
    unlink "$active" || return 1
    echo 'Original Swoole services restored and verified'
}

recover() {
    trap - EXIT INT TERM HUP
    echo 'Switch failed, restoring previous services' >&2
    if [[ -n "$previous" ]]; then
        stop_go && activate "$previous" && start_go || echo 'Go recovery incomplete' >&2
    else
        restore || echo 'Swoole recovery incomplete' >&2
    fi
    exit 1
}

if [[ ${1:-} == rollback ]]; then
    if [[ ! -L "$active" ]]; then "$legacy" verify; exit; fi
    restore
    exit
fi
[[ ${1:-} == deploy || ${1:-} == check ]]
[[ -x "$legacy" && -f "$base/runtime.env" && $(stat -c %u:%a "$base/runtime.env") == 0:600 ]] || {
    echo 'Require legacy controller and root-only /opt/szld-go/runtime.env (0600)' >&2; exit 1;
}
grep -Fxq 'ExecStart=/usr/bin/env /opt/szld-go/active/%i' "$release/szld-go@.service"
previous=
if [[ -L "$active" ]]; then
    previous=$(readlink "$active")
    [[ $previous == "$base"/releases/* && $previous != "$release" ]]
    cmp "$unit" "$previous/szld-go@.service"
    cmp "$unit" "$release/szld-go@.service"
    verify_go
else
    [[ ! -e "$active" && ! -e "$unit" && ! -L "$unit" ]]
    "$legacy" verify
    if ss -lntup | awk '$5 ~ /:7519$/ {found=1} END {exit !found}'; then
        echo 'UDP 7519 already in use' >&2; exit 1
    fi
fi
for name in redisyun gateway swooleyun; do chmod 0755 "$release/$name"; done
if [[ $1 == check ]]; then echo 'Preflight passed'; exit; fi
install -m 0600 "$base/runtime.env" "$release/runtime.env"
if [[ -f "$release/debug-logs" ]]; then
    printf '\n%s\n' REDISYUN_LOG_LEVEL=DEBUG SWOOLEYUN_LOG_LEVEL=DEBUG MESSAGE_LOG_LEVEL=DEBUG REDISYUN_ECHO_UNKNOWN=false >>"$release/runtime.env"
fi
chmod 0711 "$base" "$base/releases" "$release"
for name in redisyun message swooleyun; do
    install -d -o nobody -g nobody -m 0750 "$release/internal/$name/log"
done
chmod 0711 "$release/internal" "$release/internal/"{redisyun,message,swooleyun}
trap recover EXIT
trap 'exit 1' INT TERM HUP
if [[ -n "$previous" ]]; then
    stop_go
    activate "$release"
else
    activate "$release"
    install -m 0644 "$release/szld-go@.service" "$unit"
    systemctl daemon-reload
    "$legacy" stop 9>&-
fi
start_go
trap - EXIT INT TERM HUP
echo "Go services verified. Rollback: bash $active/switch.sh rollback"
