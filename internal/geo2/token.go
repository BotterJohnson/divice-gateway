package geo2

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
)

var tokenFormat = regexp.MustCompile("^[A-Za-z0-9._~-]{32,128}$")

// ReadToken 每次读取共享目录中的指定口令，保留启动配置作为默认值。配置异常返回空串，禁止继续鉴权或发送。
func ReadToken(dir, name, fallback string) string {
	if strings.TrimSpace(fallback) == "" {
		return ""
	}
	return readTokenFile(dir, name, fallback)
}

// readTokenFile 仅接受私有目录内的普通文件；日志脱敏时无需环境默认值。
func readTokenFile(dir, name, fallback string) string {
	if dir == "" {
		return fallback
	}
	dir = strings.TrimRight(dir, string(filepath.Separator))
	real, err := filepath.EvalSymlinks(dir)
	if !filepath.IsAbs(dir) || err != nil || real != dir {
		return ""
	}
	if d, e := os.Lstat(dir); e != nil || !d.IsDir() || runtime.GOOS != "windows" && d.Mode().Perm()&0007 != 0 {
		return ""
	}
	path := filepath.Join(dir, name)
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return fallback
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > 128 {
		return ""
	}
	data, err := os.ReadFile(path)
	if err != nil || !tokenFormat.Match(data) {
		return ""
	}
	return string(data)
}
