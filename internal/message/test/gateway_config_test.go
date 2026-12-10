// 本文件验证 UDP 业务协程数的默认值、配置优先级和输入校验。
package test

import (
	"os"
	"path/filepath"
	"testing"

	"gateway-szld/internal/message/gateway"
)

// TestUDPWorkerConfig 覆盖默认配置、dotenv 配置和环境变量覆盖。
func TestUDPWorkerConfig(t *testing.T) {
	t.Setenv("UDP_WORKERS", "")
	if err := os.Unsetenv("UDP_WORKERS"); err != nil {
		t.Fatal(err)
	}
	envFile := filepath.Join(t.TempDir(), ".env")
	if cfg, err := gateway.LoadConfig(envFile); err != nil || cfg.UDPWorkers != 2 {
		t.Fatalf("默认 UDP_WORKERS: 得到 %d 和 %v，期望 2", cfg.UDPWorkers, err)
	}
	if err := os.WriteFile(envFile, []byte("UDP_WORKERS=4\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if cfg, err := gateway.LoadConfig(envFile); err != nil || cfg.UDPWorkers != 4 {
		t.Fatalf(".env UDP_WORKERS: 得到 %d 和 %v，期望 4", cfg.UDPWorkers, err)
	}
	t.Setenv("UDP_WORKERS", "8")
	if cfg, err := gateway.LoadConfig(envFile); err != nil || cfg.UDPWorkers != 8 {
		t.Fatalf("环境变量 UDP_WORKERS: 得到 %d 和 %v，期望 8", cfg.UDPWorkers, err)
	}
	for _, value := range []string{"", "0", "-2", "1.5"} {
		t.Setenv("UDP_WORKERS", value)
		if _, err := gateway.LoadConfig(envFile); err == nil {
			t.Errorf("UDP_WORKERS=%q 应当报错", value)
		}
	}
}
