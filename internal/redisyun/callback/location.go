package callback

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// LocationTarget 只用于独立的定位 Outbox，投递时始终从配置取地址和令牌。
type LocationTarget struct {
	URL, Token string
	Settled    func(body, id string, accepted bool)
}

var (
	errLocationAck   = errors.New("定位回执未确认")
	errLocationStale = errors.New("旧定位已被业务端忽略")
)

type locationResponse struct {
	Code int `json:"code"`
	Data struct {
		EventID string `json:"event_id"`
		Result  string `json:"result"`
	} `json:"data"`
}

// checkLocationResponse 只确认业务事务已处理的事件。响应体有上限且不写日志。
func checkLocationResponse(resp *http.Response, eventID string) error {
	const limit = 4096
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	var ack locationResponse
	if err != nil || resp.StatusCode != http.StatusOK || len(body) > limit || json.Unmarshal(body, &ack) != nil || ack.Code != 1 || ack.Data.EventID != eventID {
		return errLocationAck
	}
	switch ack.Data.Result {
	case "changed", "unchanged":
		return nil
	case "stale":
		return errLocationStale
	default:
		return errLocationAck
	}
}

// settleLocation 在队列完成回写后通知内存缓存。交易回调沿用原确认流程。
func (o *Outbox) settleLocation(body, id string, accepted bool) {
	if target := o.cfg.Location; target != nil && target.Settled != nil {
		target.Settled(body, id, accepted)
	}
}
