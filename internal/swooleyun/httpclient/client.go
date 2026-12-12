// 本文件封装 swooleyun 的外部 HTTP 调用（异步回调 POST、OTA 固件 HEAD 探活与流式分块下载）。
// COMPAT: 对应 PHP RequestTool::post2 与 ShouhuojiCtl::checkfile/updatefile 的公网回环消除策略：
// 对本机公网域名/IP 的 80 端口请求通过自定义 DialContext 直连 127.0.0.1:80，同时保留原 Host 头。
package httpclient

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"gateway-szld/internal/logutil"
)

// DefaultLocalLoopbackHosts 是线上同机 Nginx 域名/IP，避免走公网回环。
var DefaultLocalLoopbackHosts = []string{
	"cbd.cbdjj.com",
	"gzh.cbdjj.com",
	"cbd.rdhkj.com",
	"47.107.102.243",
}

// Config 控制外部 HTTP 客户端的超时、回环主机和固件下载上限。
type Config struct {
	Logger             *slog.Logger
	LocalLoopbackHosts []string
	CallbackTimeout    time.Duration
	HeadTimeout        time.Duration
	DownloadTimeout    time.Duration
	MaxFirmwareBytes   int64
}

// Client 提供复用连接池的回调发送与固件下载能力。
type Client struct {
	logs           *logutil.Limiter
	callbackClient *http.Client
	headClient     *http.Client
	downloadClient *http.Client
	maxFirmware    int64
}

// New 创建外部 HTTP 客户端；三个用途共用同一带回环拨号的 Transport，按场景设置独立超时。
func New(cfg Config) *Client {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	hosts := cfg.LocalLoopbackHosts
	if len(hosts) == 0 {
		hosts = DefaultLocalLoopbackHosts
	}
	loopback := make(map[string]struct{}, len(hosts))
	for _, h := range hosts {
		if clean := strings.ToLower(strings.TrimSpace(h)); clean != "" {
			loopback[clean] = struct{}{}
		}
	}

	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		Proxy: func(req *http.Request) (*url.URL, error) {
			if req != nil && req.URL != nil {
				port := req.URL.Port()
				if port == "" || port == "80" {
					if _, ok := loopback[strings.ToLower(req.URL.Hostname())]; ok {
						return nil, nil
					}
				}
			}
			return http.ProxyFromEnvironment(req)
		},
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err == nil && port == "80" {
				if _, ok := loopback[strings.ToLower(host)]; ok {
					return dialer.DialContext(ctx, network, "127.0.0.1:80")
				}
			}
			return dialer.DialContext(ctx, network, addr)
		},
	}

	cbTimeout := cfg.CallbackTimeout
	if cbTimeout <= 0 {
		cbTimeout = 8 * time.Second
	}
	headTimeout := cfg.HeadTimeout
	if headTimeout <= 0 {
		headTimeout = 2 * time.Second
	}
	dlTimeout := cfg.DownloadTimeout
	if dlTimeout <= 0 {
		dlTimeout = 30 * time.Second
	}
	maxFW := cfg.MaxFirmwareBytes
	if maxFW <= 0 {
		maxFW = 16 << 20 // 默认 16 MiB 上限，防止异常大文件导致 OOM
	}

	return &Client{
		logs:           logutil.NewLimiter(cfg.Logger),
		callbackClient: &http.Client{Transport: transport, Timeout: cbTimeout},
		headClient:     &http.Client{Transport: transport, Timeout: headTimeout},
		downloadClient: &http.Client{Transport: transport, Timeout: dlTimeout},
		maxFirmware:    maxFW,
	}
}

// PostForm 发送 application/x-www-form-urlencoded 回调请求并返回 HTTP 状态码。
func (c *Client) PostForm(ctx context.Context, targetURL string, formBody string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, strings.NewReader(formBody))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("User-Agent", "gateway-szld-swooleyun/1.0")

	resp, err := c.callbackClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	c.logs.ObserveCallback(ctx, resp, "swooleyun", "", formBody)
	return resp.StatusCode, nil
}

// CheckFileExists 发送 HEAD 请求确认固件文件返回 HTTP 200。
// COMPAT: 对应 PHP ShouhuojiCtl::checkfile (ShouhuojiCtl.php:515-534)。
func (c *Client) CheckFileExists(ctx context.Context, fileURL string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, fileURL, nil)
	if err != nil {
		return false
	}
	resp, err := c.headClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
	return resp.StatusCode == http.StatusOK
}

// DownloadFirmware 下载固件原始字节并强制执行大小上限，避免异常文件造成内存暴涨。
func (c *Client) DownloadFirmware(ctx context.Context, fileURL string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.downloadClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("下载固件失败: HTTP %d", resp.StatusCode)
	}

	// 多读 1 字节用于判断是否超过 MaxFirmwareBytes 上限。
	limited := io.LimitReader(resp.Body, c.maxFirmware+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > c.maxFirmware {
		return nil, fmt.Errorf("固件体积超过上限 %d 字节", c.maxFirmware)
	}
	if len(data) == 0 {
		// COMPAT: 原 PHP updatefile 对 0 字节文件仍会下发 1 块全 0xFF 并报升级成功；
		// Go 显式拒绝空固件并触发失败回调，防止刷入空包导致设备变砖。
		return nil, fmt.Errorf("固件文件内容为空")
	}
	return data, nil
}
