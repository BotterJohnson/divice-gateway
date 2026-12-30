package api

import (
	"context"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"regexp"
	"strconv"
	"time"

	"gateway-szld/internal/geo2"
	"gateway-szld/internal/swooleyun/protocol"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

const amap2Path = "/api/shouhuojictl/amap2"

// Geo2Config 仅控制 09CC 下发，独立令牌缺失时拒绝受理。
type Geo2Config struct {
	Enabled      bool
	CommandToken string
	TokenDir     string
	Logger       *geo2.Logger
}

type amap2Request struct {
	MacNo     string `json:"macno"`
	RequestID string `json:"request_id"`
	ExpiresUS string `json:"expires_us"`
}

type amap2Response struct {
	Code int           `json:"code"`
	Msg  string        `json:"msg"`
	Data *amap2Receipt `json:"data,omitempty"`
}

type amap2Receipt struct {
	RequestID string `json:"request_id"`
	Result    string `json:"result"`
}

var (
	geo2MacPattern  = regexp.MustCompile("^[0-9A-F]{16}$")
	geo2IDPattern   = regexp.MustCompile("^[0-9a-f]{32}$")
	geo2TimePattern = regexp.MustCompile("^[0-9]{16}$")
)

// amap2Success 统一首次下发和重复请求的回执。
func amap2Success(id, result string) (int, amap2Response) {
	return http.StatusOK, amap2Response{Code: 1, Msg: "ok", Data: &amap2Receipt{RequestID: id, Result: result}}
}

// Amap2 处理 09CC 采集下发：独立令牌鉴权、端点/升级检查、等待登记与中继发包。
func (h *Handler) Amap2(c *gin.Context) {
	cfg := h.cfg.Geo2
	token := geo2.ReadToken(cfg.TokenDir, "command.token", cfg.CommandToken)
	if !cfg.Enabled || token == "" {
		c.JSON(http.StatusServiceUnavailable, amap2Response{Msg: "定位服务未启用"})
		return
	}
	r := c.Request
	tokens := r.Header.Values("X-Location-Command-Token")
	if len(tokens) != 1 || subtle.ConstantTimeCompare([]byte(tokens[0]), []byte(token)) != 1 {
		c.JSON(http.StatusForbidden, amap2Response{Msg: "鉴权失败"})
		return
	}
	if c.ContentType() != "application/json" {
		c.JSON(http.StatusUnsupportedMediaType, amap2Response{Msg: "仅支持 UTF-8 JSON"})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, r.Body, 4096))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		c.JSON(http.StatusRequestEntityTooLarge, amap2Response{Msg: "请求体过大"})
		return
	}
	var req amap2Request
	if err != nil || r.URL.RawQuery != "" || json.Unmarshal(body, &req, json.RejectUnknownMembers(true)) != nil ||
		!geo2MacPattern.MatchString(req.MacNo) || !geo2IDPattern.MatchString(req.RequestID) || !geo2TimePattern.MatchString(req.ExpiresUS) {
		c.JSON(http.StatusUnprocessableEntity, amap2Response{Msg: "参数错误"})
		return
	}
	expires, _ := strconv.ParseInt(req.ExpiresUS, 10, 64)
	c.JSON(h.dispatchAmap2(r.Context(), req, expires))
}

// dispatchAmap2 先检查端点和升级占用，登记后才允许中继发送。
func (h *Handler) dispatchAmap2(ctx context.Context, req amap2Request, expires int64) (int, amap2Response) {
	service := amap2Response{Msg: "定位服务不可用"}
	if expires <= time.Now().UnixMicro() {
		return http.StatusGone, amap2Response{Msg: "请求已过期"}
	}
	if h.store == nil || h.sender == nil {
		return http.StatusServiceUnavailable, service
	}
	st := h.store.Geo2Store()
	ep, err := st.Endpoint(ctx, req.MacNo)
	if err != nil && !errors.Is(err, redis.Nil) {
		return http.StatusServiceUnavailable, service
	}
	now := time.Now().UnixMicro()
	if ep.ReceivedUS <= now-deviceOnlineTTLSeconds*1_000_000 || ep.ReceivedUS > now {
		return http.StatusNotFound, amap2Response{Msg: "设备离线"}
	}
	if ep.AddrType != 0x06 {
		return http.StatusUnprocessableEntity, amap2Response{Msg: "设备地址类型无效"}
	}
	addr, err := netip.ParseAddr(ep.IP)
	if err != nil || !addr.Is4() || (!addr.IsGlobalUnicast() && !addr.IsLoopback()) || ep.Port < 1 || ep.Port > 65535 {
		return http.StatusUnprocessableEntity, amap2Response{Msg: "设备端点无效"}
	}
	upgrading, err := h.store.Geo2Upgrading(ctx, req.MacNo)
	if err != nil {
		return http.StatusServiceUnavailable, service
	}
	if upgrading || h.otaMgr.Geo2InFlight(req.MacNo) {
		return http.StatusConflict, amap2Response{Msg: "设备忙"}
	}
	frame, err := protocol.BuildAmap2(req.MacNo)
	if err != nil {
		return http.StatusServiceUnavailable, service
	}
	result, err := st.Reserve(ctx, req.MacNo, req.RequestID, ep, now, expires)
	if err != nil {
		return http.StatusServiceUnavailable, service
	}
	switch result {
	case "duplicate":
		return amap2Success(req.RequestID, result)
	case "conflict":
		return http.StatusConflict, amap2Response{Msg: "请求号冲突"}
	case "busy":
		return http.StatusConflict, amap2Response{Msg: "设备忙"}
	case "accepted":
	default:
		return http.StatusServiceUnavailable, service
	}
	if time.Now().UnixMicro() >= expires || ctx.Err() != nil {
		if err := st.Cancel(context.WithoutCancel(ctx), req.MacNo, req.RequestID); err != nil || ctx.Err() != nil {
			return 503, service
		}
		return 410, amap2Response{Msg: "请求已过期"}
	}
	err = h.sender.SendDevice(ep.IP, ep.Port, frame)
	h.cfg.Geo2.Logger.Write("command.dispatch", slog.String("macno", req.MacNo), slog.String("request_id", req.RequestID), slog.String("ip", ep.IP), slog.Int("port", ep.Port),
		slog.String("frame_hex", hex.EncodeToString(frame)), slog.Bool("sent", err == nil))
	if err != nil {
		if e := st.Cancel(context.WithoutCancel(ctx), req.MacNo, req.RequestID); e != nil {
			h.logger.Error("geo2.cancel_failed")
		}
		return 503, amap2Response{Msg: "中继发送失败"}
	}
	return amap2Success(req.RequestID, result)
}
