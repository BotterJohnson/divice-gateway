// 本文件负责加载 redisyun 服务的运行配置。
package gateway

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gateway-szld/internal/redisclient"

	"github.com/joho/godotenv"
)

// Config 保存 redisyun UDP 网关的所有运行时配置。
type Config struct {
	// UDPAddr 是设备上报与下行回包共用的 IPv4 监听地址。
	UDPAddr string

	// 本地开发用的中转监听配置（生产环境由新网关直接替换，通常不启用）。
	// 显式配置来源白名单后，即使名单中的地址全部无效，也不会启用默认本地来源规则。
	RelayHost     string   // 非空时启用中转，并参与默认监听地址的选择。
	RelayBind     string   // 中转 socket 的本地监听 IP。
	RelayPort     int      // 中转 socket 的本地端口。
	RelayAllowIPs []string // 发送中转请求的来源 IP 列表。
	RelaySecret   string   // 非空时校验中转请求中的共享密钥。

	// 并发与每设备弹性队列配置：按 macno 独立排队 + 共享 worker 池，取消固定分片满即丢。
	Workers           int   // REDISYUN_WORKERS，共享业务 worker 数（默认 64，兼容回落 REDISYUN_SHARDS）。
	MaxPendingBytes   int64 // REDISYUN_MAX_PENDING_BYTES，全局内存缓冲预算上限（默认 128 MiB）。
	CoalesceHeartbeat bool  // REDISYUN_COALESCE_HEARTBEAT，是否合并同设备队尾相邻 0902 心跳（默认 true）。
	Shards            int   // 历史兼容字段（REDISYUN_SHARDS），未设置 Workers 时作为回落值。
	ShardQueueSize    int   // 历史兼容字段（REDISYUN_SHARD_QUEUE_SIZE），已不再触发 256 满即丢。

	// Redis 双库连接配置：DB 0（默认无前缀）和 DB 12（默认前缀 gdnjzncdxt_）。
	MainRedis    redisclient.RedisConfig // 保存设备地址、机型、上报结果和交易回调的客户端配置。
	DeviceRedis  redisclient.RedisConfig // 查询控制心跳回包状态的客户端配置，拥有独立连接池。
	DevicePrefix string                  // 状态库键名前缀，后接设备机号。
	RedisTimeout time.Duration           // 单次 Redis 操作共享其调用方的剩余上下文期限。

	DisableLegacyGeoCapture bool   // 只关闭 0902/09C8 新坐标采集，零值沿用旧行为。
	Geo2URL                 string // 仅配置完整 collect 地址时启用 2.0。
	Geo2TokenDir            string
	Geo2Token               string // collect 独立令牌，不与旧 report 混用。
	Geo2PayloadKey          string // 兼容旧配置，内存队列不使用密钥。
	Geo2LogDir              string // 专用业务日志目录，默认使用 LogDir 下的 geo2。

	// 异步 HTTP 回调配置。
	// 设置 CallbackURL 后，选中的固定域名保留原路径并舍弃原查询参数，另一个固定域名跳过投递。
	LocationURL            string        // 仅定位回调使用的完整地址，留空关闭。
	LocationToken          string        // 定位专用共享令牌，不写入日志和队列。
	CallbackURL            string        // 可选的测试回调基地址。
	CallbackHost           string        // 开启改写时选用的原始回调域名。
	CallbackDialTimeout    time.Duration // 建立 TCP 连接的超时。
	CallbackRequestTimeout time.Duration // HTTP 请求的总超时，含读取响应体。
	CriticalQueueSize      int           // 固定高优回调的等待队列容量。
	CriticalWorkers        int           // 固定高优回调的 worker 数。
	DynamicMaxInFlight     int           // 动态交易回调共享的 worker 数。
	DynamicMaxQueued       int           // 动态共享队列容量，同时用作单目标待处理任务配额。
	HeartbeatQueueSize     int           // CBD 和 GZH 各自的心跳队列容量。
	HeartbeatWorkers       int           // CBD 和 GZH 各自的心跳 worker 数。
	LocalLoopbackHosts     []string      // 访问端口 80 时直连本机的目标域名或 IP。

	// 交易回调可靠投递配置：待投记录保存在 DB0，失败按退避重试，重启后继续补投。
	OutboxWorkers      int           // 投递协程数，限制同一下游的并发请求。
	OutboxPollInterval time.Duration // 认领到期记录的轮询间隔。
	OutboxLeaseTTL     time.Duration // 单条记录的处理租约，进程退出后自动过期。
	OutboxRetention    time.Duration // 待投与死信记录的保留时长。
	OutboxDedupeTTL    time.Duration // 成功投递后事件去重标记的保留时长。
	OutboxRetryBase    time.Duration // 首次失败后的重试间隔。
	OutboxRetryMax     time.Duration // 重试间隔上限。
	OutboxMaxAttempts  int           // 单条记录最大投递次数，0 表示不限。
	OutboxMaxPending   int           // 待投队列数量上限。
	OutboxWakeQueue    int           // 本地唤醒通道容量。

	// 日志与调试行为。
	LogLevel          slog.Level    // 输出到标准错误与日志文件的最低日志级别。
	LogDir            string        // 按日期滚动的日志文件目录，默认 internal/redisyun/log；留空则仅输出到标准错误。
	LogRetentionDays  int           // 日志文件最多保留天数（默认 15 天，0 表示不自动清理）。
	EchoUnknownPacket bool          // 是否向非设备包返回 Received: 回显。
	ShutdownTimeout   time.Duration // UDP 分片与 HTTP 回调共用的排空期限。
}

// DefaultLocalLoopbackHosts 是需要强制直连 127.0.0.1:80 的本机公网域名/IP。
var DefaultLocalLoopbackHosts = []string{
	"cbd.cbdjj.com",
	"gzh.cbdjj.com",
	"cbd.rdhkj.com",
	"47.107.102.243",
}

// LoadConfig 从环境变量与可选 .env 文件读取 redisyun 配置。
// COMPAT: PHP gfun.php:5-6,13-14 仅从 getenv 读取 REDIS_HOST/REDIS_PORT/REDIS_PASSWORD；
// Go 额外支持 .env 文件以及历史拼写 REDIS_PROT / REDIS_PASSWD，进程环境变量优先于 .env 文件。
func LoadConfig(envFile string) (Config, error) {
	values, err := godotenv.Read(envFile)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return Config{}, fmt.Errorf("读取配置文件 %q 失败: %w", envFile, err)
	}

	host := strings.TrimSpace(lookupSetting(values, "127.0.0.1", "REDIS_HOST"))
	if host == "" {
		return Config{}, errors.New("REDIS_HOST 不能为空")
	}
	port, err := parsePort(lookupSetting(values, "6379", "REDIS_PORT", "REDIS_PROT"), "REDIS_PORT")
	if err != nil {
		return Config{}, err
	}
	password := lookupSetting(values, "ld12345", "REDIS_PASSWORD", "REDIS_PASSWD")

	mainDB, err := parseNonNegInt(lookupSetting(values, "0", "REDISYUN_MAIN_DB"), "REDISYUN_MAIN_DB")
	if err != nil {
		return Config{}, err
	}
	deviceDB, err := parseNonNegInt(lookupSetting(values, "12", "REDISYUN_DEVICE_DB"), "REDISYUN_DEVICE_DB")
	if err != nil {
		return Config{}, err
	}
	poolSize, err := parsePositiveInt(lookupSetting(values, "128", "REDISYUN_REDIS_POOL_SIZE"), "REDISYUN_REDIS_POOL_SIZE")
	if err != nil {
		return Config{}, err
	}

	// 业务库和状态库共用连接参数，但各自创建客户端和连接池。
	redisAddr := net.JoinHostPort(host, strconv.Itoa(port))
	baseRedis := redisclient.RedisConfig{
		Addr:         redisAddr,
		Password:     password,
		PoolSize:     poolSize,
		MinIdleConns: min(16, poolSize),
		DialTimeout:  1 * time.Second,
		ReadTimeout:  1 * time.Second,
		WriteTimeout: 1 * time.Second,
	}
	mainRedis := baseRedis
	mainRedis.DB = mainDB
	deviceRedis := baseRedis
	deviceRedis.DB = deviceDB

	udpAddr := strings.TrimSpace(lookupSetting(values, "0.0.0.0:7518", "REDISYUN_UDP_ADDR"))
	if udpAddr == "" {
		return Config{}, errors.New("REDISYUN_UDP_ADDR 不能为空")
	}

	// 优先在环境与 .env 中查找新配置 REDISYUN_WORKERS；仅当两处均未设置时才回落到旧配置 REDISYUN_SHARDS，
	// 避免进程环境中残留无效的废弃 REDISYUN_SHARDS 覆盖 .env 中有效的 REDISYUN_WORKERS。
	rawWorkers, ok := lookupKeyAcrossSources(values, "REDISYUN_WORKERS")
	if !ok {
		if legacyShards, hasLegacy := lookupKeyAcrossSources(values, "REDISYUN_SHARDS"); hasLegacy {
			rawWorkers = legacyShards
		} else {
			rawWorkers = "64"
		}
	}
	workers, err := parsePositiveInt(rawWorkers, "REDISYUN_WORKERS")
	if err != nil {
		return Config{}, err
	}
	shards := workers
	shardQueueSize := 256
	if rawLegacyQueue := strings.TrimSpace(lookupSetting(values, "", "REDISYUN_SHARD_QUEUE_SIZE")); rawLegacyQueue != "" {
		if parsed, parseErr := parsePositiveInt(rawLegacyQueue, "REDISYUN_SHARD_QUEUE_SIZE"); parseErr == nil {
			shardQueueSize = parsed
		}
	}
	maxPendingBytes, err := parsePositiveInt64(lookupSetting(values, strconv.FormatInt(128<<20, 10), "REDISYUN_MAX_PENDING_BYTES"), "REDISYUN_MAX_PENDING_BYTES")
	if err != nil {
		return Config{}, err
	}
	coalesceHeartbeat := true
	if rawCoalesce := strings.TrimSpace(lookupSetting(values, "", "REDISYUN_COALESCE_HEARTBEAT")); rawCoalesce != "" {
		parsed, err := strconv.ParseBool(rawCoalesce)
		if err != nil {
			return Config{}, fmt.Errorf("REDISYUN_COALESCE_HEARTBEAT 无效: %w", err)
		}
		coalesceHeartbeat = parsed
	}

	// COMPAT: PHP 默认关闭中转。Go 同机部署默认只在环回地址收取下行，显式空值仍关闭中转。
	relayHost := strings.TrimSpace(lookupSetting(values, "127.0.0.1", "DEVICE_RELAY_HOST"))
	relayPortValue := strings.TrimSpace(lookupSetting(values, "", "DEVICE_RELAY_PORT"))
	if relayPortValue == "" {
		relayPortValue = "7519"
	}
	relayPort, err := parsePort(relayPortValue, "DEVICE_RELAY_PORT")
	if err != nil {
		return Config{}, err
	}
	relayBind := strings.TrimSpace(lookupSetting(values, "", "DEVICE_RELAY_BIND"))
	if relayBind == "" && relayHost != "" {
		if relayHost == "127.0.0.1" || relayHost == "localhost" {
			relayBind = "127.0.0.1"
		} else {
			relayBind = "0.0.0.0"
		}
	}
	relayAllowIPs := splitCSV(lookupSetting(values, "", "DEVICE_RELAY_ALLOW_IPS"))
	relaySecret := lookupSetting(values, "", "DEVICE_RELAY_SECRET")

	logLevel := slog.LevelInfo
	if rawLevel := strings.TrimSpace(lookupSetting(values, "", "REDISYUN_LOG_LEVEL", "LOG_LEVEL")); rawLevel != "" {
		if err := logLevel.UnmarshalText([]byte(rawLevel)); err != nil {
			return Config{}, fmt.Errorf("无效的日志级别 %q: %w", rawLevel, err)
		}
	}

	// COMPAT: PHP redisreal.php:139-147 无条件回显 "Received:" . $data；
	// Go 默认仅在 DEBUG 级别或 SZLD_ENV=development 时开启，正式环境（INFO）默认关闭，可通过 REDISYUN_ECHO_UNKNOWN=true 恢复。
	defaultEcho := logLevel <= slog.LevelDebug || strings.EqualFold(strings.TrimSpace(lookupSetting(values, "", "SZLD_ENV")), "development")
	echoUnknown := defaultEcho
	if rawEcho := strings.TrimSpace(lookupSetting(values, "", "REDISYUN_ECHO_UNKNOWN")); rawEcho != "" {
		parsed, err := strconv.ParseBool(rawEcho)
		if err != nil {
			return Config{}, fmt.Errorf("REDISYUN_ECHO_UNKNOWN 无效: %w", err)
		}
		echoUnknown = parsed
	}

	criticalQueue, err := parsePositiveInt(lookupSetting(values, "2048", "REDISYUN_CRITICAL_QUEUE_SIZE"), "REDISYUN_CRITICAL_QUEUE_SIZE")
	if err != nil {
		return Config{}, err
	}
	criticalWorkers, err := parsePositiveInt(lookupSetting(values, "16", "REDISYUN_CRITICAL_WORKERS"), "REDISYUN_CRITICAL_WORKERS")
	if err != nil {
		return Config{}, err
	}
	heartbeatQueue, err := parsePositiveInt(lookupSetting(values, "4096", "REDISYUN_HEARTBEAT_QUEUE_SIZE"), "REDISYUN_HEARTBEAT_QUEUE_SIZE")
	if err != nil {
		return Config{}, err
	}
	heartbeatWorkers, err := parsePositiveInt(lookupSetting(values, "16", "REDISYUN_HEARTBEAT_WORKERS"), "REDISYUN_HEARTBEAT_WORKERS")
	if err != nil {
		return Config{}, err
	}

	// 交易回调用 Redis 待投队列补投，轮询与重试参数均可用环境变量调整，单位写在键名中。
	outboxWorkers, err := parsePositiveInt(lookupSetting(values, strconv.Itoa(max(2, criticalWorkers/4)), "REDISYUN_OUTBOX_WORKERS"), "REDISYUN_OUTBOX_WORKERS")
	if err != nil {
		return Config{}, err
	}
	outboxPoll, err := parsePositiveDuration(lookupSetting(values, "500", "REDISYUN_OUTBOX_POLL_MS"), "REDISYUN_OUTBOX_POLL_MS", time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	outboxLease, err := parsePositiveDuration(lookupSetting(values, "30", "REDISYUN_OUTBOX_LEASE_SECONDS"), "REDISYUN_OUTBOX_LEASE_SECONDS", time.Second)
	if err != nil {
		return Config{}, err
	}
	outboxRetryBase, err := parsePositiveDuration(lookupSetting(values, "1000", "REDISYUN_OUTBOX_RETRY_BASE_MS"), "REDISYUN_OUTBOX_RETRY_BASE_MS", time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	outboxRetryMax, err := parsePositiveDuration(lookupSetting(values, "300", "REDISYUN_OUTBOX_RETRY_MAX_SECONDS"), "REDISYUN_OUTBOX_RETRY_MAX_SECONDS", time.Second)
	if err != nil {
		return Config{}, err
	}
	outboxMaxAttempts, err := parseNonNegInt(lookupSetting(values, "20", "REDISYUN_OUTBOX_MAX_ATTEMPTS"), "REDISYUN_OUTBOX_MAX_ATTEMPTS")
	if err != nil {
		return Config{}, err
	}
	outboxMaxPending, err := parsePositiveInt(lookupSetting(values, "100000", "REDISYUN_OUTBOX_MAX_PENDING"), "REDISYUN_OUTBOX_MAX_PENDING")
	if err != nil {
		return Config{}, err
	}
	outboxRetention, err := parsePositiveDuration(lookupSetting(values, "168", "REDISYUN_OUTBOX_RETENTION_HOURS"), "REDISYUN_OUTBOX_RETENTION_HOURS", time.Hour)
	if err != nil {
		return Config{}, err
	}
	outboxDedupe, err := parsePositiveDuration(lookupSetting(values, "24", "REDISYUN_OUTBOX_DEDUPE_HOURS"), "REDISYUN_OUTBOX_DEDUPE_HOURS", time.Hour)
	if err != nil {
		return Config{}, err
	}
	outboxWakeQueue, err := parsePositiveInt(lookupSetting(values, "256", "REDISYUN_OUTBOX_WAKE_QUEUE"), "REDISYUN_OUTBOX_WAKE_QUEUE")
	if err != nil {
		return Config{}, err
	}

	logDir := strings.TrimSpace(lookupSetting(values, "internal/redisyun/log", "REDISYUN_LOG_DIR"))
	capture, err := strconv.ParseBool(strings.TrimSpace(lookupSetting(values, "1", "REDISYUN_LEGACY_GEO_CAPTURE")))
	if err != nil {
		return Config{}, errors.New("REDISYUN_LEGACY_GEO_CAPTURE 必须是布尔值")
	}
	logRetentionDays, err := parseNonNegInt(lookupSetting(values, "15", "REDISYUN_LOG_RETENTION_DAYS"), "REDISYUN_LOG_RETENTION_DAYS")
	if err != nil {
		return Config{}, err
	}

	// Redis 操作、回调请求和关停的时限由此处统一设置，未暴露为环境变量。
	// 动态 09C0 通道的容量与 worker 数从固定高优通道的配置推导。
	cfg := Config{
		UDPAddr:                udpAddr,
		RelayHost:              relayHost,
		RelayBind:              relayBind,
		RelayPort:              relayPort,
		RelayAllowIPs:          relayAllowIPs,
		RelaySecret:            relaySecret,
		Workers:                workers,
		MaxPendingBytes:        maxPendingBytes,
		CoalesceHeartbeat:      coalesceHeartbeat,
		Shards:                 shards,
		ShardQueueSize:         shardQueueSize,
		MainRedis:              mainRedis,
		DeviceRedis:            deviceRedis,
		DevicePrefix:           lookupSetting(values, "gdnjzncdxt_", "REDISYUN_DEVICE_PREFIX"),
		RedisTimeout:           500 * time.Millisecond,
		LocationURL:            strings.TrimSpace(lookupSetting(values, "", "REDISYUN_LOCATION_URL")),
		LocationToken:          strings.TrimSpace(lookupSetting(values, "", "SZLD_GEO_TOKEN")),
		CallbackURL:            strings.TrimSpace(lookupSetting(values, "", "DEVICE_CALLBACK_URL")),
		CallbackHost:           strings.TrimSpace(lookupSetting(values, "cbd.cbdjj.com", "DEVICE_CALLBACK_HOST")),
		CallbackDialTimeout:    5 * time.Second,
		CallbackRequestTimeout: 8 * time.Second,
		CriticalQueueSize:      criticalQueue,
		CriticalWorkers:        criticalWorkers,
		DynamicMaxInFlight:     max(2, criticalWorkers/2),
		DynamicMaxQueued:       max(64, criticalQueue/4),
		HeartbeatQueueSize:     heartbeatQueue,
		HeartbeatWorkers:       heartbeatWorkers,
		LocalLoopbackHosts:     append([]string(nil), DefaultLocalLoopbackHosts...),
		OutboxWorkers:          outboxWorkers,
		OutboxPollInterval:     outboxPoll,
		OutboxLeaseTTL:         outboxLease,
		OutboxRetention:        outboxRetention,
		OutboxDedupeTTL:        outboxDedupe,
		OutboxRetryBase:        outboxRetryBase,
		OutboxRetryMax:         outboxRetryMax,
		OutboxMaxAttempts:      outboxMaxAttempts,
		OutboxMaxPending:       outboxMaxPending,
		OutboxWakeQueue:        outboxWakeQueue,
		LogLevel:               logLevel,
		LogDir:                 logDir,
		LogRetentionDays:       logRetentionDays,
		EchoUnknownPacket:      echoUnknown,
		ShutdownTimeout:        10 * time.Second,

		DisableLegacyGeoCapture: !capture,
		Geo2URL:                 strings.TrimSpace(lookupSetting(values, "", "REDISYUN_GEO2_URL")),
		Geo2TokenDir:            lookupSetting(values, "", "SZLD_GEO2_TOKEN_DIR"),
		Geo2Token:               lookupSetting(values, "", "SZLD_GEO2_CALLBACK_TOKEN"),
		Geo2PayloadKey:          lookupSetting(values, "", "REDISYUN_GEO2_PAYLOAD_KEY", "SZLD_GEO2_QUEUE_SECRET"),
		Geo2LogDir:              strings.TrimSpace(lookupSetting(values, "", "SZLD_GEO2_LOG_DIR")),
	}
	if err := cfg.validateLocation(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// validateLocation 只允许固定路径，明文 HTTP 仅用于同机回环，避免令牌随错误配置流出。
func (cfg Config) validateLocation() error {
	if cfg.Geo2URL != "" && (strings.TrimSpace(cfg.Geo2Token) == "" || cfg.geo2LogPath() == "") {
		return errors.New("定位 2.0 需要回调令牌和日志目录")
	}
	if cfg.LocationURL == "" {
		return nil
	}
	u, err := url.Parse(cfg.LocationURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.EscapedPath() != "/api/device_location/report" {
		return errors.New("REDISYUN_LOCATION_URL 必须是本站设备定位回调完整地址")
	}
	loopback := net.ParseIP(u.Hostname()).IsLoopback() || strings.EqualFold(u.Hostname(), "localhost")
	if u.Scheme != "https" && !(loopback && u.Scheme == "http") {
		return errors.New("定位回调仅允许 HTTPS 或本机回环 HTTP")
	}
	if len(cfg.LocationToken) < 32 || strings.ContainsAny(cfg.LocationToken, "\r\n\x00") {
		return errors.New("SZLD_GEO_TOKEN 需要至少 32 字节的单行密钥")
	}
	return nil
}

// geo2LogPath 与下发端一样默认使用服务日志的专用子目录，禁用普通文件时必须显式指定。
func (cfg Config) geo2LogPath() string {
	if cfg.Geo2LogDir != "" || cfg.LogDir == "" {
		return cfg.Geo2LogDir
	}
	return filepath.Join(cfg.LogDir, "geo2")
}

// lookupKeyAcrossSources 按“进程环境优先于 .env”查找单个配置键。
func lookupKeyAcrossSources(values map[string]string, key string) (string, bool) {
	if value, ok := os.LookupEnv(key); ok {
		return value, true
	}
	if value, ok := values[key]; ok {
		return value, true
	}
	return "", false
}

// lookupSetting 先检查进程环境，再读取配置文件。同一来源优先使用靠前的键名。
// 显式的空值也会覆盖文件，可用于清除 Redis 密码或关闭回调改写。
func lookupSetting(values map[string]string, fallback string, keys ...string) string {
	for _, key := range keys {
		if value, ok := os.LookupEnv(key); ok {
			return value
		}
	}
	for _, key := range keys {
		if value, ok := values[key]; ok {
			return value
		}
	}
	return fallback
}

func parsePort(raw, name string) (int, error) {
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || v < 1 || v > 65535 {
		return 0, fmt.Errorf("%s 必须是 1 到 65535 之间的整数", name)
	}
	return v, nil
}

func parsePositiveInt(raw, name string) (int, error) {
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || v < 1 {
		return 0, fmt.Errorf("%s 必须是正整数", name)
	}
	return v, nil
}

func parsePositiveInt64(raw, name string) (int64, error) {
	v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || v < 1 {
		return 0, fmt.Errorf("%s 必须是正整数", name)
	}
	return v, nil
}

func parseNonNegInt(raw, name string) (int, error) {
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || v < 0 {
		return 0, fmt.Errorf("%s 必须是非负整数", name)
	}
	return v, nil
}

// parsePositiveDuration 解析正整数配置并换算成时长，键名中的单位由调用方指定。
func parsePositiveDuration(raw, name string, unit time.Duration) (time.Duration, error) {
	v, err := parsePositiveInt(raw, name)
	if err != nil {
		return 0, err
	}
	return time.Duration(v) * unit, nil
}

// splitCSV 解析逗号分隔的设置并丢弃空项，调用方负责校验每项的含义。
func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
