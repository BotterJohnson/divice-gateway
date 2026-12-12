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
sed "s|/opt/szld-go|$root/go|g" "$(dirname "$0")/szld-go@.service" >"$release/szld-go@.service"
cd "$release"
touch gateway swooleyun redisyun "$root/live" "$root/go/runtime.env"
chmod 0600 "$root/go/runtime.env"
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
other=$root/go/releases/second
mkdir "$other"
cp switch.sh szld-go@.service gateway swooleyun redisyun "$other/"
cp "$root/bin/curl" "$root/good"
echo '[[ $(readlink "$root/go/active") != */second ]] || exit 1' >"$root/bin/curl"
cat "$root/good" >>"$root/bin/curl"
if bash "$other/switch.sh" deploy; then exit 1; fi
[[ $(readlink "$root/go/active") == "$release" && -f $root/go-live ]]
cp "$root/good" "$root/bin/curl"
bash "$other/switch.sh" deploy
[[ $(readlink "$root/go/active") == "$other" ]]
bash "$other/switch.sh" rollback
bash switch.sh rollback
echo 'exit 1' >"$root/bin/curl"
if bash switch.sh deploy; then exit 1; fi
[[ -f $root/live && ! -L $root/go/active ]]
