// 本文件基于 Gin 构建 swooleyun 的 HTTP 路由、中间件与 EasySwoole 路径兼容层。
package api

import (
	"log/slog"
	"net/http"
	"strings"
	"time"

	"gateway-szld/internal/logutil"

	"github.com/gin-gonic/gin"
)

// NewRouter 创建配置好的 Gin Engine，统一注入 trace_id、结构化访问日志与 Recovery。
func NewRouter(h *Handler, logger *slog.Logger) *gin.Engine {
	if logger == nil {
		logger = slog.Default()
	}

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(traceAndAccessLogMiddleware(logger.With("component", "http")))
	r.Use(gin.CustomRecovery(func(c *gin.Context, recovered any) {
		logger.ErrorContext(c.Request.Context(), "http.panic_recovered", "panic", recovered, "path", c.Request.URL.Path)
		writeJSON(c, 0, "", "服务内部错误")
		c.Abort()
	}))

	// 健康检查与欢迎页（对齐 PHP Index::index 与 Api\Index::index）
	r.Any("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", []byte("<h1>:)</h1><p>DLC 机器云平台</p>"))
	})
	r.Any("/api", func(c *gin.Context) {
		c.String(http.StatusOK, "this is api index")
	})
	r.Any("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	// ShouhuojiCtl 全部 9 个业务控制接口（同时支持 GET 与 POST，对齐 EasySwoole 默认分发行为）
	ctl := r.Group("/api/shouhuojictl")
	{
		ctl.Any("", func(c *gin.Context) { c.String(http.StatusOK, "this is api index") })
		ctl.Any("/start", h.Start)
		ctl.Any("/stop", h.Stop)
		ctl.Any("/mode", h.Mode)
		ctl.Any("/modeset", h.ModeSet)
		ctl.Any("/prescription", h.Prescription)
		ctl.Any("/amap", h.Amap)
		ctl.Any("/check_upgrade", h.CheckUpgrade)
		ctl.Any("/upgrade", h.Upgrade)
		ctl.Any("/sendmessage", h.SendMessage)
	}

	// 新定位只注册 POST，其他路径保留 Gin 默认的 404 行为。
	r.POST(amap2Path, h.Amap2)
	// 保持定位接口错误方法的 JSON 回执。
	r.NoRoute(func(c *gin.Context) {
		if c.Request.URL.Path == amap2Path {
			c.Header("Allow", "POST")
			c.AbortWithStatusJSON(405, amap2Response{Msg: "仅支持 POST"})
		}
	})

	return r
}

// NewHTTPHandler 返回包装了 EasySwoole 路径规范化层的 http.Handler。
// 在进入 Gin 路由树匹配前将大小写与 .html / /index.html 统一规范化为小写无后缀路径，
// 零重派开销，同时完整兼容原 PHP EasySwoole 的 URL 写法。
func NewHTTPHandler(h *Handler, logger *slog.Logger) http.Handler {
	engine := NewRouter(h, logger)
	// 仅旧路由接受 EasySwoole 别名，避免新接口出现未声明的入口或重定向。
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if norm := normalizeEasySwoolePath(req.URL.Path); norm != req.URL.Path {
			if norm == amap2Path {
				http.NotFound(w, req)
				return
			}
			req.URL.Path = norm
		}
		engine.ServeHTTP(w, req)
	})
}

// normalizeEasySwoolePath 将 EasySwoole 风格路径规范为小写无后缀形式：
// 例如 "/api/ShouhuojiCtl/modeSet/index.html" -> "/api/shouhuojictl/modeset"
// "/api/ShouhuojiCtl/start.html" -> "/api/shouhuojictl/start"
// "/api/" -> "/api"
func normalizeEasySwoolePath(rawPath string) string {
	p := strings.ToLower(strings.TrimSpace(rawPath))
	if p == "" || p == "/" {
		return "/"
	}
	for strings.HasSuffix(p, "/") && len(p) > 1 {
		p = strings.TrimSuffix(p, "/")
	}
	if strings.HasSuffix(p, "/index.html") {
		p = strings.TrimSuffix(p, "/index.html")
	} else {
		// COMPAT: 对齐 PHP UrlParser::pathInfo (pathinfo($path)['filename'])，剥离末段任意扩展名（如 .html/.php）。
		lastSlash := strings.LastIndexByte(p, '/')
		if dot := strings.LastIndexByte(p, '.'); dot > lastSlash+1 {
			p = p[:dot]
		}
	}
	if p == "" || p == "/index" {
		return "/"
	}
	if strings.HasSuffix(p, "/index") {
		p = strings.TrimSuffix(p, "/index")
	}
	if p == "" {
		return "/"
	}
	return p
}

// traceAndAccessLogMiddleware 为每次 HTTP 请求绑定 trace_id（优先沿用 X-Trace-Id）并输出精简访问日志。
func traceAndAccessLogMiddleware(logger *slog.Logger) gin.HandlerFunc {
	logs := logutil.NewLimiter(logger)
	// 定位接口不用调用方传入的追踪号，防止请求号及鉴权数据进入普通日志。
	return func(c *gin.Context) {
		start := time.Now()
		traceID := strings.TrimSpace(c.GetHeader("X-Trace-Id"))
		if traceID == "" || c.Request.URL.Path == amap2Path {
			traceID = logutil.NewTraceID()
		}
		ctx := logutil.WithTraceStart(logutil.WithTraceID(c.Request.Context(), traceID), start)
		c.Request = c.Request.WithContext(ctx)
		c.Header("X-Trace-Id", traceID)

		c.Next()

		cost := time.Since(start)
		status := c.Writer.Status()
		// 定位只记固定路径、状态和耗时，不接收代理头带入的 IP 或其他业务字段。
		attrs := []any{"path", amap2Path, "status", status, "cost", cost}
		if c.Request.URL.Path != amap2Path {
			attrs = []any{
				"method", c.Request.Method,
				"path", c.Request.URL.Path,
				"status", status,
				"client_ip", c.ClientIP(),
				"cost", cost,
			}
			for _, key := range []string{"business_code", "macno", "udid", "failure_reason", "offline_reason"} {
				if value, ok := c.Get(key); ok {
					attrs = append(attrs, key, value)
				}
			}
		}
		if status >= 500 {
			logger.ErrorContext(ctx, "http.request", attrs...)
		} else if _, failed := c.Get("failure_reason"); failed && c.GetString("offline_reason") == "" {
			logs.LimitedContext(ctx, slog.LevelWarn, "http.business_failed", attrs...)
			logger.DebugContext(ctx, "http.request", attrs...)
		} else if status >= 400 || cost >= 2*time.Second {
			logger.WarnContext(ctx, "http.request", attrs...)
		} else {
			logger.DebugContext(ctx, "http.request", attrs...)
		}
	}
}
