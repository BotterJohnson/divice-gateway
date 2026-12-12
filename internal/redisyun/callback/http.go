// 本文件集中回调 HTTP 客户端的构造、目标改写规则与稳定事件 ID 的生成，供内存分发器和可靠待投队列共用。
package callback

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	hostCBD = "cbd.cbdjj.com"
	hostGZH = "gzh.cbdjj.com"
)

// loopbackHostSet 规范化本机回环目标集合，忽略大小写与空白。
func loopbackHostSet(hosts []string) map[string]struct{} {
	set := make(map[string]struct{}, len(hosts))
	for _, h := range hosts {
		set[strings.ToLower(strings.TrimSpace(h))] = struct{}{}
	}
	return set
}

// newCallbackHTTPClient 构造回调专用客户端：复用连接池、对端口 80 的本机目标直连回环地址，并设置总超时。
// COMPAT: 对应 PHP request.php:35-39 (CURLOPT_RESOLVE) 与 request.php:47 (CURLOPT_CONNECTTIMEOUT=5)；
// Go 额外对回环目标绕过 HTTP_PROXY/HTTPS_PROXY，并增加总请求超时，防止慢下游拖满 worker。
func newCallbackHTTPClient(cfg Config) *http.Client {
	loopback := loopbackHostSet(cfg.LocalLoopbackHosts)
	dialer := &net.Dialer{
		Timeout:   cfg.CallbackDialTimeout,
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		Proxy: func(req *http.Request) (*url.URL, error) {
			if req != nil && req.URL != nil {
				port := req.URL.Port()
				// 省略端口也参与代理判断，实际改拨到环回仍取决于 DialContext 收到的端口是否为 80。
				if port == "" || port == "80" {
					if _, ok := loopback[strings.ToLower(req.URL.Hostname())]; ok {
						return nil, nil
					}
				}
			}
			return http.ProxyFromEnvironment(req)
		},
		MaxIdleConns:        256,              // 全局最大空闲长连接数，覆盖高优与多 Host 心跳并发
		MaxIdleConnsPerHost: 64,               // 单 Host 最大空闲连接数（高于默认 2，减少高频回调频繁建连）
		IdleConnTimeout:     90 * time.Second, // 空闲连接最长保活时间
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
	return &http.Client{
		Transport: transport,
		Timeout:   cfg.CallbackRequestTimeout,
	}
}

// rewriteCallbackURL 把选中的 CBD 或 GZH 回调指向配置的基地址，其他目标保留原地址。
// 第二个返回值表示是否继续投递；未选中的固定目标在改写模式下直接跳过。
func rewriteCallbackURL(baseURL, wantHost, raw string) (string, bool) {
	if raw == "" {
		return "", false
	}
	if baseURL == "" {
		return raw, true
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw, true
	}
	host := strings.ToLower(parsed.Hostname())
	if host == hostCBD || host == hostGZH {
		want := strings.ToLower(wantHost)
		if want == "" {
			want = hostCBD
		}
		if host != want {
			return "", false
		}
		// 对齐 PHP redisreal.php:1078-1086 rtrim($callbackUrl, '/') . parse_url($url, PHP_URL_PATH)：保留原始转义路径，不附带原 query。
		return strings.TrimRight(baseURL, "/") + parsed.EscapedPath(), true
	}
	return raw, true
}

// BuildEventID 用事件名、稳定业务字段和原始目标域名拼出幂等事件 ID。
// 字段必须来自设备报文本身（如机号、流水、状态），不能包含接收时间，否则重复报文无法去重。
func BuildEventID(event string, parts ...string) string {
	segments := make([]string, 0, len(parts)+1)
	segments = append(segments, event)
	for _, p := range parts {
		if p != "" {
			segments = append(segments, p)
		}
	}
	return strings.Join(segments, "-")
}
