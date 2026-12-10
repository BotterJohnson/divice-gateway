// 本文件负责读取消息网关的运行配置。
package gateway

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

const (
	// 默认 2 个协程并发处理 UDP 报文。
	defaultUDPWorkers       = 2
	defaultLogDir           = "internal/message/log"
	defaultLogRetentionDays = 15
)

// Config 保存消息网关的运行配置。
type Config struct {
	UDPWorkers       int        // UDP 收包转发协程数。
	LogLevel         slog.Level // 输出到标准错误与日志文件的最低日志级别。
	LogDir           string     // 按天日志文件目录，默认 internal/message/log；留空仅输出到标准错误。
	LogRetentionDays int        // 日志最多保留天数，默认 15 天（0 表示不自动清理）。
}

// LoadConfig 读取消息网关配置，环境变量优先于可选的 .env 文件。
func LoadConfig(envFile string) (Config, error) {
	var values map[string]string
	if envFile != "" {
		var err error
		values, err = godotenv.Read(envFile)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return Config{}, fmt.Errorf("读取网关配置文件 %q 失败", envFile)
		}
	}

	cfg := Config{
		UDPWorkers:       defaultUDPWorkers,
		LogLevel:         slog.LevelInfo,
		LogDir:           defaultLogDir,
		LogRetentionDays: defaultLogRetentionDays,
	}

	if raw, ok := lookupSetting(values, "UDP_WORKERS"); ok {
		workers, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || workers < 1 {
			return Config{}, errors.New("UDP_WORKERS 必须是正整数")
		}
		cfg.UDPWorkers = workers
	}

	if raw, ok := lookupSetting(values, "MESSAGE_LOG_LEVEL"); ok && strings.TrimSpace(raw) != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(strings.TrimSpace(raw))); err != nil {
			return Config{}, fmt.Errorf("MESSAGE_LOG_LEVEL 无效: %w", err)
		}
	}

	if raw, ok := lookupSetting(values, "MESSAGE_LOG_DIR"); ok {
		cfg.LogDir = strings.TrimSpace(raw)
	}

	if raw, ok := lookupSetting(values, "MESSAGE_LOG_RETENTION_DAYS"); ok && strings.TrimSpace(raw) != "" {
		days, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || days < 0 {
			return Config{}, errors.New("MESSAGE_LOG_RETENTION_DAYS 必须是非负整数")
		}
		cfg.LogRetentionDays = days
	}

	return cfg, nil
}

func lookupSetting(values map[string]string, key string) (string, bool) {
	if value, ok := os.LookupEnv(key); ok {
		return value, true
	}
	if values != nil {
		if value, ok := values[key]; ok {
			return value, true
		}
	}
	return "", false
}
