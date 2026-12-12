#!/usr/bin/env bash
# Exercise both recovery paths using disposable files and fake service commands.
set -euo pipefail
[[ $EUID == 0 ]]
root=$(mktemp -d)
trap 'rm -rf -- "$root"' EXIT
export root PATH="$root/bin:$PATH"
release=$root/go/releases/test
mkdir -p "$release" "$root/bin" "$root/web"
sed -e "s|/opt/szld-go|$root/go|g;s|/data/szld|$root/web|g;s|/opt/szld-swoole/control|$root/bin/control|g;s|/www/server/php/71/bin/php|$root/bin/php|g;s|/etc/systemd/system|$root|g;s|/etc/init.d/php-fpm-71|$root/bin/fpm|g;s/-g nobody/-g root/g" "$(dirname "$0")/switch.sh" >"$release/switch.sh"
cd "$release"
touch gateway swooleyun redisyun szld-go@.service prepare.php "$root/live"
for f in common/model/DeviceOrder.php api/controller/Index.php api/controller/Device.php common/library/GatewayDelivery.php; do
    mkdir -p "application/$(dirname "$f")" "$root/web/application/$(dirname "$f")"
    echo new > "application/$f"
    if [[ $f != common/library/* ]]; then echo old > "$root/web/application/$f"; fi
done
(cd "$root/web" && sha256sum application/*/*/*.php) >legacy.sha256
for cmd in php fpm; do ln -s /bin/true "$root/bin/$cmd"; done
cat >"$root/bin/control" <<'EOF'
#!/bin/bash
case $1 in
verify) test -f "$root/live";;
stop) rm "$root/live";;
start) touch "$root/live";;
esac
EOF
cat >"$root/bin/systemctl" <<'EOF'
#!/bin/bash
case $1 in
show) echo MainPID=42;;
start) touch "$root/go-live";;
stop) rm -f "$root/go-live";;
esac
EOF
cat >"$root/bin/ss" <<'EOF'
#!/bin/bash
if [[ -f $root/go-live ]]; then
    for p in 7518 7519 9999 19999 8082; do echo "udp UNCONN 0 0 127.0.0.1:$p pid=42,"; done
fi
EOF
echo 'echo "{\"status\":\"ok\"}"' >"$root/bin/curl"
chmod +x "$root/bin/"{curl,control,systemctl,ss}
bash switch.sh check
[[ -f $root/live && ! -e runtime.env ]]
bash switch.sh deploy
[[ ! -f $root/live && -L $root/go/active ]]
bash switch.sh rollback
bash switch.sh rollback
echo 'exit 1' >"$root/bin/curl"
if bash switch.sh deploy; then exit 1; fi
[[ -f $root/live && ! -L $root/go/active && ! -e $root/web/application/common/library/GatewayDelivery.php ]]
cd "$root/web"
sha256sum -c "$release/legacy.sha256"
