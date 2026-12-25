package redisyun_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"gateway-szld/internal/redisclient"
	"gateway-szld/internal/redisyun/gateway"
	"gateway-szld/internal/redisyun/store"
)

// TestLocalLocationGateway 仅显式联调时运行，目标固定到本机现有 Redis 和 PHP 8080。
// 使用 PHP 本地测试夹具的专用机号。禁止普通心跳发往外网，不操作已有队列或真实设备。
func TestLocalLocationGateway(t *testing.T) {
	if os.Getenv("SZLD_LOCATION_LOCAL_TEST") != "1" {
		t.Skip("未启用本机联调")
	}
	const mac = "FEDA459661600001"
	ctx := t.Context()
	// 只使用本机既有的 DB0 和 DB12，不切换数据库或重置任何库。
	connect := func(db int) *redisclient.RedisUtil {
		t.Helper()
		c, err := redisclient.NewRedisUtil(ctx, redisclient.RedisConfig{
			Addr: "127.0.0.1:6379", DB: db, Password: os.Getenv("REDIS_PASSWORD"),
		})
		if err != nil {
			t.Fatal(err)
		}
		// 等所有调用完成后再释放连接。
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	main, dev := connect(0), connect(12)
	own := []string{mac + ":COM", mac + ":09C8", mac + ":jump"}
	for _, key := range append(own, mac+"_mtype", "redisyun:cb:pending", "redisyun:geo:pending", "redisyun:geo:index", "redisyun:geo:queue:"+mac) {
		if exists, err := main.Exists(ctx, key); err != nil || exists {
			t.Fatalf("测试要求原队列和测试机号未占用: %s %v", key, err)
		}
	}
	// 仅回收本次创建的合成设备缓存。正常投递生成的随机去重键自动过期。
	defer func() {
		if _, err := main.Del(context.Background(), own...); err != nil {
			t.Error(err)
		}
	}()
	cfg := gateway.Config{
		UDPAddr: "127.0.0.1:0", Workers: 2, CoalesceHeartbeat: true,
		CallbackURL: "http://127.0.0.1:8080", CallbackHost: "skip.invalid",
		CallbackDialTimeout: time.Second, CallbackRequestTimeout: 5 * time.Second, HeartbeatQueueSize: 64,
		LocationURL: "http://127.0.0.1:8080" + locationPath, LocationToken: os.Getenv("SZLD_GEO_TOKEN"),
		OutboxPollInterval: 50 * time.Millisecond, OutboxDedupeTTL: 2 * time.Second, OutboxMaxAttempts: 3,
		OutboxRetryBase: 100 * time.Millisecond, OutboxRetention: time.Minute,
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	// 两次启动均只在测试进程内绑定临时回环端口，第二次用空缓存检查 PHP 幂等。
	run := func(restart bool) {
		t.Helper()
		st := store.NewStore(main, dev, "gdnjzncdxt_", time.Second)
		srv, err := gateway.StartServer(ctx, cfg, st, log)
		if err != nil {
			t.Fatal(err)
		}
		// 先排空队列再关闭连接，避免下一轮与前一轮同时处理。
		defer func() {
			drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := srv.Shutdown(drain); err != nil {
				t.Error(err)
			}
		}()
		a := locationBeat(mac, "113.123456", "23")
		b := locationBeat(mac, "113.123457", "23")
		zero := locationBeat(mac, "0", "0")
		packets := [][]byte{zero, a, a, append(locationReply(mac, "113.123457", "23", 0), b...), b, zero, a, zero}
		want := uint64(3)
		if restart {
			packets = [][]byte{a, a, zero}
			want = 1
		}
		for _, pkt := range packets {
			if len(sendUDPAndReadReply(t, srv.Addr(), pkt)) != 29 {
				t.Fatal("ACK 异常")
			}
		}
		m := srv.Metrics()
		// 以 PHP 已确认、Redis 已出队为准，不能只看收到 HTTP 响应。
		waitFor(t, 10*time.Second, func() bool {
			pending, err := main.Exists(ctx, "redisyun:geo:index")
			return err == nil && !pending && (m.CallbackDurableSucceeded.Load() >= want || m.CallbackDurableDead.Load() > 0)
		}, "本机 PHP 确认与 Redis 出队")
		t.Logf("restart=%v UDP=%d 入队=%d 成功=%d 重试=%d 死信=%d", restart, len(packets), m.CallbackDurableSaved.Load(), m.CallbackDurableSucceeded.Load(), m.CallbackDurableRetried.Load(), m.CallbackDurableDead.Load())
		if m.CallbackDurableSaved.Load() != want || m.CallbackDurableSucceeded.Load() != want || m.CallbackDurableDead.Load() != 0 || m.CallbackDurablePersistFailed.Load() != 0 {
			t.Fatal("定位确认数量异常")
		}
	}
	run(false)
	run(true)
}
