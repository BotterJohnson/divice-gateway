package gateway

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestLocationConfig 未开启时保持原行为，显式配置时严格限制令牌和回调地址。
func TestLocationConfig(t *testing.T) {
	const path = "/api/device_location/report"
	token := strings.Repeat("g", 32)
	for _, tc := range []struct {
		target, key string
		ok          bool
	}{
		{"", "", true},
		{"https://example.test" + path, token, true},
		{"http://127.0.0.1:8080" + path, token, true},
		{"http://[::1]:8080" + path, token, true},
		{"http://example.test" + path, token, false},
		{"https://example.test" + path, "short", false},
		{"https://example.test" + path, token + "\nmalformed", false},
		{"https://example.test" + path + "?token=secret", token, false},
		{"https://user@example.test" + path, token, false},
		{"https://example.test/api/device/notify", token, false},
	} {
		t.Setenv("REDISYUN_LOCATION_URL", tc.target)
		t.Setenv("SZLD_GEO_TOKEN", tc.key)
		cfg, err := LoadConfig(filepath.Join(t.TempDir(), "empty.env"))
		if tc.ok != (err == nil) || err == nil && cfg.LocationURL != tc.target {
			t.Fatalf("target=%s err=%v", tc.target, err)
		}
		if err != nil && strings.Contains(err.Error(), token) {
			t.Fatal("配置异常泄露令牌")
		}
	}
}
