<#
.SYNOPSIS
    RedisYun 日志维护脚本（Windows PowerShell）：仅保留最近 N 天（默认 15 天）的 redisyun-YYYY-MM-DD.log。
.EXAMPLE
    .\cleanup_logs.ps1 -RetentionDays 15
#>
param(
    [int]$RetentionDays = $(if ($env:REDISYUN_LOG_RETENTION_DAYS) { [int]$env:REDISYUN_LOG_RETENTION_DAYS } else { 15 }),
    [string]$LogDir = $(if ($env:REDISYUN_LOG_DIR) { $env:REDISYUN_LOG_DIR } else { $PSScriptRoot })
)

if ($RetentionDays -lt 1) {
    Write-Error "[cleanup_logs] 无效的保留天数: $RetentionDays"
    exit 1
}

if (-not (Test-Path -LiteralPath $LogDir)) {
    Write-Output "[cleanup_logs] 日志目录不存在，跳过: $LogDir"
    exit 0
}

$cutoff = (Get-Date).Date.AddDays(-($RetentionDays - 1))
$removed = 0

Get-ChildItem -LiteralPath $LogDir -File -Filter "redisyun-*.log" | ForEach-Object {
    if ($_.Name -match '^redisyun-(\d{4}-\d{2}-\d{2})\.log$') {
        $fileDate = [datetime]::ParseExact($Matches[1], 'yyyy-MM-dd', $null)
        if ($fileDate -lt $cutoff) {
            Remove-Item -LiteralPath $_.FullName -Force
            Write-Output "[cleanup_logs] 已删除过期日志: $($_.FullName)"
            $removed++
        }
    }
}

Write-Output "[cleanup_logs] 完成: dir=$LogDir retention_days=$RetentionDays cutoff=$($cutoff.ToString('yyyy-MM-dd')) removed=$removed"
