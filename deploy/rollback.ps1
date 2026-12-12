# Restore the original PHP deployment without depending on either local checkout or the Go toolchain.
param([string]$Target = 'root@47.107.102.243')
$ErrorActionPreference = 'Stop'
if ($Target -notmatch '^root@[a-zA-Z0-9.-]+$') { throw 'Expected root@hostname' }
ssh -o BatchMode=yes $Target 'if test -L /opt/szld-go/active; then bash /opt/szld-go/active/switch.sh rollback; else /opt/szld-swoole/control verify; fi'
if ($LASTEXITCODE -ne 0) { throw 'Rollback verification failed. The backup is retained.' }
