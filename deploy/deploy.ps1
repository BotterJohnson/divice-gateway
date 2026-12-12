# Build a Linux release from the two workspaces. Only -Deploy switches the live services.
param(
    [string]$Target = 'root@47.107.102.243',
    [string]$PhpRoot = 'D:\Botter\WorkProject\szld',
    [switch]$Deploy,
    [switch]$BuildOnly
)
$ErrorActionPreference = 'Stop'
if ($Deploy -and $BuildOnly) { throw 'Choose either -BuildOnly or -Deploy' }
if ($Target -notmatch '^root@[a-zA-Z0-9.-]+$') { throw 'Expected root@hostname' }

# Native processes in Windows PowerShell do not automatically throw on a nonzero exit.
function Invoke-Checked([string]$Program, [string[]]$Arguments) {
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Program exited with $LASTEXITCODE" }
}

$version = [Guid]::NewGuid().ToString('N')
$stage = Join-Path ([IO.Path]::GetTempPath()) "szld-go-$version"
$remote = "/opt/szld-go/releases/$version"
$archive = "$stage.tar.gz"
$oldOS, $oldArch, $oldCgo = $env:GOOS, $env:GOARCH, $env:CGO_ENABLED
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    New-Item -ItemType Directory -Path $stage | Out-Null
    $env:GOOS = 'linux'
    $env:GOARCH = 'amd64'
    $env:CGO_ENABLED = '0'
    foreach ($name in 'redisyun','gateway','swooleyun') {
        Invoke-Checked go @('build','-trimpath','-o',"$stage/$name","./cmd/$name")
    }
    foreach ($file in 'switch.sh','prepare.php','szld-go@.service','legacy.sha256') {
        $content = [IO.File]::ReadAllText((Join-Path $PSScriptRoot $file)).Replace("`r`n","`n")
        [IO.File]::WriteAllText("$stage/$file", $content, [Text.UTF8Encoding]::new($false))
    }
    foreach ($file in 'common/library/GatewayDelivery.php','api/controller/Device.php','common/model/DeviceOrder.php','api/controller/Index.php') {
        $dest = "$stage/application/$file"
        New-Item -ItemType Directory -Force -Path (Split-Path $dest -Parent) | Out-Null
        Copy-Item -LiteralPath "$PhpRoot/application/$file" -Destination $dest
    }
    Invoke-Checked tar @('-czf',$archive,'-C',$stage,'.')
    Write-Host "Release package: $archive"
    if ($BuildOnly) { return }
    $hash = (Get-FileHash -Algorithm SHA256 -LiteralPath $archive).Hash.ToLowerInvariant()
    Invoke-Checked ssh @('-o','BatchMode=yes',$Target,"umask 077 && mkdir -p /opt/szld-go/releases && mkdir $remote")
    Invoke-Checked scp @('-o','BatchMode=yes',$archive,"${Target}:$remote/bundle.tgz")
    $mode = if ($Deploy) { 'deploy' } else { 'check' }
    $command = "cd $remote && echo '$hash  bundle.tgz' | sha256sum -c - && tar -xzf bundle.tgz && bash ./switch.sh $mode"
    Invoke-Checked ssh @('-o','BatchMode=yes',$Target,$command)
} finally {
    $env:GOOS, $env:GOARCH, $env:CGO_ENABLED = $oldOS, $oldArch, $oldCgo
    Pop-Location
}
