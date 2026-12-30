package callback

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"time"

	"gateway-szld/internal/geo2"
	"gateway-szld/internal/redisyun/protocol"
)

var geo2Mac = regexp.MustCompile("^[0-9A-F]{16}$")

type Geo2 struct {
	TokenDir         string
	store            *geo2.Store
	targetURL, token string
	log              *geo2.Logger
	client           *http.Client
	jobs             chan geo2Job
}

type geo2Job struct {
	id, event string
	body      []byte
	deadline  time.Time
}

type geo2Collection struct {
	Mac        string `json:"macno"`
	RequestID  string `json:"request_id"`
	Source     string `json:"source"`
	ReceivedUS string `json:"received_us"`
	protocol.Geo2Reply
}

// NewGeo2 仅在本进程缓冲回调，禁止重定向携带令牌。
func NewGeo2(st *geo2.Store, url, token string, log *geo2.Logger) *Geo2 {
	client := &http.Client{Timeout: 3 * time.Second,
		// 跨地址重定向不能转发业务凭证。
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Geo2{store: st, targetURL: url, token: token, log: log, client: client, jobs: make(chan geo2Job, 2048)}
}

// Accept 校验应答并认领等待记录，队列满时不阻塞 UDP。
func (g *Geo2) Accept(ctx context.Context, mac, ip string, port int, receivedUS int64, reply protocol.Geo2Reply) (bool, error) {
	if !geo2Mac.MatchString(mac) || receivedUS < 1_000_000_000_000_000 || receivedUS > 9_999_999_999_999_999 {
		return false, errors.New("定位回包机号或收包时间无效")
	}
	if reply.Status != 0 {
		reply.Sample = nil
	} else if s := reply.Sample; reply.Format != 1 || s == nil ||
		len(s.Diu)+len(s.Network)+len(s.BTS)+len(s.NearBTS)+len(s.HistoryBTS)+len(s.MMAC)+len(s.MACs) > 65535-6 {
		return false, errors.New("定位成功回包的格式或样本无效")
	}
	id, err := g.store.ClaimReply(ctx, mac, ip, port, receivedUS)
	if err != nil || id == "" {
		return false, err
	}
	body, err := json.Marshal(geo2Collection{mac, id, "09CC", strconv.FormatInt(receivedUS, 10), reply})
	if err != nil {
		return false, err
	}
	var nonce [16]byte
	rand.Read(nonce[:])
	job := geo2Job{id, hex.EncodeToString(nonce[:]), body, time.UnixMicro(receivedUS).Add(120 * time.Second)}
	select {
	case g.jobs <- job:
		g.record("enqueue", job, 0)
		return true, nil
	default:
		g.record("dropped", job, 0)
		return false, errors.New("定位回调队列已满")
	}
}

// record 入队时记录完整采集 JSON 便于排障，投递阶段仅记录关联标识。
func (g *Geo2) record(event string, j geo2Job, status int) {
	attrs := []slog.Attr{slog.String("request_id", j.id), slog.String("event_id", j.event), slog.Int("status", status)}
	if event == "enqueue" {
		attrs = append(attrs, slog.String("request", string(j.body)))
	}
	g.log.Write("collect."+event, attrs...)
}

// Run 启动四个并发投递协程，退出前等待全部停止。
func (g *Geo2) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range 4 {
		// 每个协程独立完成一条回调的全部重试。
		wg.Go(func() {
			for ctx.Err() == nil {
				select {
				case <-ctx.Done():
					return
				case j := <-g.jobs:
					g.deliver(ctx, j)
				}
			}
		})
	}
	wg.Wait()
}

// deliver 以收包时间为基准限制总时长，重试沿用事件号。
func (g *Geo2) deliver(ctx context.Context, j geo2Job) {
	ctx, cancel := context.WithDeadline(ctx, j.deadline)
	defer cancel()
	var status int
	for delay := time.Second; ctx.Err() == nil; delay = min(delay*2, 8*time.Second) {
		var ok bool
		status, ok = g.post(ctx, j)
		if ok {
			g.record("confirmed", j, status)
			return
		}
		if status == 409 || status == 422 {
			break
		}
		g.record("retry", j, status)
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
	}
	g.record("dropped", j, status)
}

// post 仅认可 PHP 明确返回的三种成功结果。
func (g *Geo2) post(ctx context.Context, j geo2Job) (int, bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.targetURL, bytes.NewReader(j.body))
	if err != nil {
		return 0, false
	}
	req.Header.Set("Content-Type", "application/json")
	token := geo2.ReadToken(g.TokenDir, "callback.token", g.token)
	if token == "" {
		return 0, false
	}
	req.Header.Set("X-Location-Token", token)
	req.Header.Set("X-Gateway-Event-Id", j.event)
	req.Header.Set("X-Trace-Id", j.id)
	resp, err := g.client.Do(req)
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	var ack struct {
		Code int
		Data struct{ Result string }
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if resp.StatusCode != 200 || err != nil || len(b) > 4096 || json.Unmarshal(b, &ack) != nil || ack.Code != 1 {
		return resp.StatusCode, false
	}
	r := ack.Data.Result
	return 200, r == "accepted" || r == "duplicate" || r == "stale"
}
