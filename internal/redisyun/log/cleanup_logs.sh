#!/usr/bin/env bash
# RedisYun 日志维护脚本（Linux）：仅保留最近 N 天（默认 15 天）的 redisyun-YYYY-MM-DD.log。
# 用法：
#   ./cleanup_logs.sh [保留天数] [日志目录]
# 定时任务示例（crontab -e，每天凌晨 03:10 执行）：
#   10 3 * * * /bin/bash /path/to/gateway-szld/internal/redisyun/log/cleanup_logs.sh 15 >> /var/log/redisyun-log-cleanup.log 2>&1

set -euo pipefail

RETENTION_DAYS="${1:-${REDISYUN_LOG_RETENTION_DAYS:-15}}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="${2:-${REDISYUN_LOG_DIR:-$SCRIPT_DIR}}"

if ! [[ "$RETENTION_DAYS" =~ ^[0-9]+$ ]] || [ "$RETENTION_DAYS" -lt 1 ]; then
  echo "[cleanup_logs] 无效的保留天数: $RETENTION_DAYS" >&2
  exit 1
fi

if [ ! -d "$LOG_DIR" ]; then
  echo "[cleanup_logs] 日志目录不存在，跳过: $LOG_DIR"
  exit 0
fi

# 按文件名中的日期（redisyun-YYYY-MM-DD.log）清理早于保留窗口的日志，避免误删其他文件。
CUTOFF_DATE="$(date -d "-$((RETENTION_DAYS - 1)) days" +%Y-%m-%d)"
REMOVED=0

shopt -s nullglob
for file in "$LOG_DIR"/redisyun-????-??-??.log; do
  base="$(basename "$file")"
  file_date="${base#redisyun-}"
  file_date="${file_date%.log}"
  if [[ "$file_date" < "$CUTOFF_DATE" ]]; then
    rm -f -- "$file"
    echo "[cleanup_logs] 已删除过期日志: $file"
    REMOVED=$((REMOVED + 1))
  fi
done

echo "[cleanup_logs] 完成: dir=$LOG_DIR retention_days=$RETENTION_DAYS cutoff=$CUTOFF_DATE removed=$REMOVED"
