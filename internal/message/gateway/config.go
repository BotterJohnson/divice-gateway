// 本文件负责读取消息网关的运行配置。
package gateway

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

// 定义2个协程并发处理udp报文
const defaultUDPWorkers = 2

// Config 保存消息网关的运行配置。
type Config struct {
	UDPWorkers int
}

// LoadConfig 读取 UDP 协程数，环境变量优先于可选的 .env 文件。
func LoadConfig(envFile string) (Config, error) {
	raw, found := os.LookupEnv("UDP_WORKERS")
	if !found && envFile != "" {
		values, err := godotenv.Read(envFile)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return Config{}, fmt.Errorf("读取网关配置文件 %q 失败", envFile)
		}
		raw, found = values["UDP_WORKERS"]
	}
	if !found {
		return Config{UDPWorkers: defaultUDPWorkers}, nil
	}

	workers, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || workers < 1 {
		return Config{}, errors.New("UDP_WORKERS 必须是正整数")
	}
	return Config{UDPWorkers: workers}, nil
}
