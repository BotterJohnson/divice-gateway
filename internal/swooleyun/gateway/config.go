// 本文件加载 swooleyun HTTP 控制面网关的全部运行配置。
// 读取优先级固定为：进程环境变量 > .env 配置文件 > 程序默认值（与线上 PHP 端口/参数保持一致）。
package gateway

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"gateway-szld/internal/redisclient"
	"gateway-szld/internal/swooleyun/api"
	"gateway-szld/internal/swooleyun/httpclient"

	"github.com/joho/godotenv"
)

const (
	defaultHTTPAddr         = "0.0.0.0:8082"
	defaultUDPBindAddr      = "0.0.0.0:7518"
	defaultRelayPort        = 7519
	defaultMessageHost      = "127.0.0.1"
	defaultMessagePort      = 19999
	defaultRedisPoolSize    = 64
	defaultRedisTimeout     = 1500 * time.Millisecond
	defaultSyncWait         = 5 * time.Second
	defaultStopWait         = 5 * time.Second
	defaultCheckUpgradeWait = 20 * time.Second
	defaultStartDelay       = 15 * time.Second
	defaultPollInterval     = 100 * time.Millisecond
	defaultMaxStartWatchers = 2048
	defaultOTAMaxWorkers    = 8
	defaultOTAChunkTimeout  = 15 * time.Second
	defaultOTAMaxFWBytes    = int64(16 << 20) // 16 MiB
	defaultShutdownTimeout  = 10 * time.Second
	defaultLogLevel         = "INFO"
	defaultLogDir           = "internal/swooleyun/log"
	defaultLogRetentionDays = 15
)

// Config 汇总 swooleyun 服务所需的 HTTP、Redis、UDP、OTA、回调与日志配置。
type Config struct {
	Geo2               api.Geo2Config
	HTTPAddr           string
	Redis              redisclient.RedisConfig
	RedisTimeout       time.Duration
	UDPBindAddr        string
	RelayHost          string
	RelayPort          int
	RelaySecret        string
	MessageAddr        string
	LocalLoopbackHosts []string
	SyncWaitTimeout    time.Duration
	StopWaitTimeout    time.Duration
	CheckUpgradeWait   time.Duration
	StartCallbackDelay time.Duration
	PollInterval       time.Duration
	MaxStartWatchers   int
	OTAMaxWorkers      int
	OTAChunkTimeout    time.Duration
	OTAMaxFWBytes      int64
	ShutdownTimeout    time.Duration
	LogLevel           slog.Level
	LogDir             string
	LogRetentionDays   int
}

// LoadConfig 从可选的 envFile 与进程环境变量加载并校验配置。
func LoadConfig(envFile string) (Config, error) {
	fileValues := map[string]string{}
	if envFile != "" {
		values, err := godotenv.Read(envFile)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return Config{}, fmt.Errorf("读取配置文件 %s 失败: %w", envFile, err)
		}
		if err == nil {
			fileValues = values
		}
	}

	// 保留令牌和中继密钥的原始字节，环境变量优先于文件。
	lookupRaw := func(keys ...string) (string, bool) {
		for _, k := range keys {
			if v, ok := os.LookupEnv(k); ok {
				return v, true
			}
		}
		for _, k := range keys {
			if v, ok := fileValues[k]; ok {
				return v, true
			}
		}
		return "", false
	}

	// 普通配置去掉两端空白。
	lookup := func(keys ...string) (string, bool) {
		v, ok := lookupRaw(keys...)
		return strings.TrimSpace(v), ok
	}

	// 未配置或空字符串时保留服务默认值。
	strVal := func(def string, keys ...string) string {
		if v, ok := lookup(keys...); ok && v != "" {
			return v
		}
		return def
	}

	// 整数配置解析错误由调用方按配置项处理。
	intVal := func(def int, keys ...string) (int, error) {
		v, ok := lookup(keys...)
		if !ok || v == "" {
			return def, nil
		}
		n, err := strconv.Atoi(v)
		if err != nil {
			return 0, fmt.Errorf("配置项 %s=%q 不是合法整数: %w", keys[0], v, err)
		}
		return n, nil
	}

	redisHost := strVal("127.0.0.1", "REDIS_HOST")
	redisPort, err := intVal(6379, "REDIS_PORT", "REDIS_PROT")
	if err != nil || redisPort < 1 || redisPort > 65535 {
		return Config{}, fmt.Errorf("无效的 REDIS_PORT: %v", err)
	}
	redisPassword := ""
	if v, ok := lookup("REDIS_PASSWORD", "REDIS_PASSWD"); ok {
		redisPassword = v
	}
	redisDB, err := intVal(0, "SWOOLEYUN_REDIS_DB", "REDIS_DB")
	if err != nil || redisDB < 0 {
		return Config{}, fmt.Errorf("无效的 SWOOLEYUN_REDIS_DB: %v", err)
	}
	redisPoolSize, err := intVal(defaultRedisPoolSize, "SWOOLEYUN_REDIS_POOL_SIZE")
	if err != nil || redisPoolSize <= 0 {
		return Config{}, fmt.Errorf("无效的 SWOOLEYUN_REDIS_POOL_SIZE")
	}

	// COMPAT: PHP 默认直发。Go 同机部署默认交给 redisyun 下发，显式空值仍选择直连。
	relayHost, configured := lookup("DEVICE_RELAY_HOST")
	if !configured {
		relayHost = "127.0.0.1"
	}
	// 与 redisyun 按原始字节比较密钥，保留引号内或进程环境变量中的空格。
	relaySecret, _ := lookupRaw("DEVICE_RELAY_SECRET")
	relayPort, err := intVal(defaultRelayPort, "DEVICE_RELAY_PORT")
	if err != nil || relayPort < 1 || relayPort > 65535 {
		return Config{}, fmt.Errorf("无效的 DEVICE_RELAY_PORT")
	}

	msgAddr, hasMsgAddr := lookup("SWOOLEYUN_MESSAGE_ADDR")
	if !hasMsgAddr || msgAddr == "" {
		msgHost := strVal(defaultMessageHost, "MESSAGE_HOST")
		if msgHost == "0.0.0.0" {
			// COMPAT: PHP send19999 默认连 "0.0.0.0:19999"，在 Windows 下不可作为目标地址，归一到环回。
			msgHost = "127.0.0.1"
		}
		msgPort, err := intVal(defaultMessagePort, "MESSAGE_PORT")
		if err != nil || msgPort < 1 || msgPort > 65535 {
			return Config{}, fmt.Errorf("无效的 MESSAGE_PORT")
		}
		msgAddr = net.JoinHostPort(msgHost, strconv.Itoa(msgPort))
	}

	stopWaitSec, err := intVal(int(defaultStopWait/time.Second), "SWOOLEYUN_STOP_WAIT_SECONDS")
	if err != nil || stopWaitSec < 0 {
		return Config{}, fmt.Errorf("无效的 SWOOLEYUN_STOP_WAIT_SECONDS")
	}

	otaWorkers, err := intVal(defaultOTAMaxWorkers, "SWOOLEYUN_OTA_WORKERS")
	if err != nil || otaWorkers <= 0 {
		return Config{}, fmt.Errorf("无效的 SWOOLEYUN_OTA_WORKERS")
	}

	otaMaxMB, err := intVal(16, "SWOOLEYUN_OTA_MAX_MB")
	if err != nil || otaMaxMB <= 0 {
		return Config{}, fmt.Errorf("无效的 SWOOLEYUN_OTA_MAX_MB")
	}

	logRetention, err := intVal(defaultLogRetentionDays, "SWOOLEYUN_LOG_RETENTION_DAYS")
	if err != nil || logRetention < 0 {
		return Config{}, fmt.Errorf("无效的 SWOOLEYUN_LOG_RETENTION_DAYS")
	}

	logDir := defaultLogDir
	if v, ok := lookup("SWOOLEYUN_LOG_DIR"); ok {
		logDir = v
	}

	loopbackHosts := httpclient.DefaultLocalLoopbackHosts
	if raw, ok := lookup("SWOOLEYUN_LOCAL_LOOPBACK_HOSTS"); ok && raw != "" {
		parts := strings.Split(raw, ",")
		custom := make([]string, 0, len(parts))
		for _, p := range parts {
			if s := strings.TrimSpace(p); s != "" {
				custom = append(custom, s)
			}
		}
		if len(custom) > 0 {
			loopbackHosts = custom
		}
	}

	var logLevel slog.Level
	logLevelStr := strings.ToUpper(strVal(defaultLogLevel, "SWOOLEYUN_LOG_LEVEL", "LOG_LEVEL"))
	if err := logLevel.UnmarshalText([]byte(logLevelStr)); err != nil {
		return Config{}, fmt.Errorf("无效的日志等级 %q: %w", logLevelStr, err)
	}

	commandToken, _ := lookupRaw("SZLD_GEO2_COMMAND_TOKEN")
	cfg := Config{
		Geo2: api.Geo2Config{
			Enabled:      strVal("1", "SWOOLEYUN_GEO2_ENABLE") == "1",
			CommandToken: commandToken,
		},
		HTTPAddr: strVal(defaultHTTPAddr, "SWOOLEYUN_HTTP_ADDR"),
		Redis: redisclient.RedisConfig{
			Addr:         net.JoinHostPort(redisHost, strconv.Itoa(redisPort)),
			Password:     redisPassword,
			DB:           redisDB,
			PoolSize:     redisPoolSize,
			MinIdleConns: min(16, redisPoolSize),
			DialTimeout:  time.Second,
			ReadTimeout:  time.Second,
			WriteTimeout: time.Second,
		},
		RedisTimeout:       defaultRedisTimeout,
		UDPBindAddr:        strVal(defaultUDPBindAddr, "SWOOLEYUN_UDP_BIND_ADDR"),
		RelayHost:          relayHost,
		RelayPort:          relayPort,
		RelaySecret:        relaySecret,
		MessageAddr:        msgAddr,
		LocalLoopbackHosts: loopbackHosts,
		SyncWaitTimeout:    defaultSyncWait,
		StopWaitTimeout:    time.Duration(stopWaitSec) * time.Second,
		CheckUpgradeWait:   defaultCheckUpgradeWait,
		StartCallbackDelay: defaultStartDelay,
		PollInterval:       defaultPollInterval,
		MaxStartWatchers:   defaultMaxStartWatchers,
		OTAMaxWorkers:      otaWorkers,
		OTAChunkTimeout:    defaultOTAChunkTimeout,
		OTAMaxFWBytes:      int64(otaMaxMB) << 20,
		ShutdownTimeout:    defaultShutdownTimeout,
		LogLevel:           logLevel,
		LogDir:             logDir,
		LogRetentionDays:   logRetention,
	}
	return cfg, nil
}
