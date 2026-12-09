// 本文件负责读取消息服务的 Redis 连接配置。
package redisclient

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

// RedisConfig 保存单节点 Redis 的连接配置。
type RedisConfig struct {
	Addr     string
	Password string
	DB       int
}

// LoadRedisConfig 读取 Redis 配置，进程环境变量优先于指定的可选 .env 文件。
func LoadRedisConfig(envFile string) (RedisConfig, error) {
	values, err := godotenv.Read(envFile)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return RedisConfig{}, fmt.Errorf("读取 Redis 配置文件 %q 失败", envFile)
	}

	host := strings.TrimSpace(redisSetting(values, "127.0.0.1", "REDIS_HOST"))
	if host == "" {
		return RedisConfig{}, errors.New("REDIS_HOST 不能为空")
	}
	// 兼容旧配置中的 REDIS_PROT，优先采用同一来源中的 REDIS_PORT。
	port, err := strconv.Atoi(redisSetting(values, "6379", "REDIS_PORT", "REDIS_PROT"))
	if err != nil || port < 1 || port > 65535 {
		return RedisConfig{}, errors.New("REDIS_PORT 或 REDIS_PROT 必须是 1 到 65535 之间的整数")
	}
	db, err := strconv.Atoi(redisSetting(values, "0", "REDIS_DB"))
	if err != nil || db < 0 {
		return RedisConfig{}, errors.New("REDIS_DB 必须是非负整数")
	}

	return RedisConfig{
		Addr:     net.JoinHostPort(host, strconv.Itoa(port)),
		Password: redisSetting(values, "", "REDIS_PASSWD"),
		DB:       db,
	}, nil
}

// redisSetting 按来源优先级查找配置，同一来源按键名顺序查找。
func redisSetting(values map[string]string, fallback string, keys ...string) string {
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
