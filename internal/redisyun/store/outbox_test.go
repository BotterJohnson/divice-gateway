// 本文件用 miniredis 隔离验证 DB0 待投队列的原子写入、租约认领、完成去重与死信语义。
package store

import (
	"context"
	"strings"
	"testing"
	"time"

	"gateway-szld/internal/redisclient"

	"github.com/alicebob/miniredis/v2"
)

// newOutboxStore 创建只使用 DB0 的存储实例，设备状态库复用同一连接即可。
func newOutboxStore(t *testing.T) (*Store, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	util, err := redisclient.NewRedisUtil(context.Background(), redisclient.RedisConfig{Addr: mr.Addr(), DB: 0})
	if err != nil {
		t.Fatalf("连接 miniredis 失败: %v", err)
	}
	t.Cleanup(func() { _ = util.Close() })
	return NewStore(util, util, "", time.Second), mr
}

// zMembers 返回 ZSET 成员，空键与真实 Redis 一样返回空切片。
func zMembers(t *testing.T, mr *miniredis.Miniredis, key string) []string {
	t.Helper()
	members, err := mr.ZMembers(key)
	if err != nil {
		if strings.Contains(err.Error(), "no such key") {
			return nil
		}
		t.Fatalf("读取 ZSET %s 失败: %v", key, err)
	}
	return members
}

// 测试用待投队列上限，足够覆盖用例记录数即可。
const testMaxPending = 1000

// testRecord 构造一条内容稳定、便于断言的待投记录。
func testRecord(eventID string) CallbackRecord {
	return CallbackRecord{
		EventID: eventID,
		Event:   "start",
		URL:     "http://cbd.cbdjj.com/api/device/notify/type/start",
		Body:    "code=1&data%5Bsysnum%5D=1",
		TraceID: "trace-1",
	}
}

// TestSaveCallbackDeletesMonitorAfterPersist 验证记录与待投索引落库后才删除开机监控键。
func TestSaveCallbackDeletesMonitorAfterPersist(t *testing.T) {
	st, mr := newOutboxStore(t)
	ctx := context.Background()
	const monitorKey = "0862813083763345:response_12345"
	mr.Set(monitorKey, "1")

	res, err := st.SaveCallback(ctx, testRecord("evt-1"), monitorKey, time.Hour, testMaxPending)
	if err != nil {
		t.Fatalf("写入待投记录失败: %v", err)
	}
	if res != CallbackCreated {
		t.Fatalf("首次写入结果应为 CallbackCreated，实际=%v", res)
	}
	if mr.Exists(monitorKey) {
		t.Fatalf("记录落库后应删除开机监控键")
	}
	if !mr.Exists(callbackJobKey("evt-1")) {
		t.Fatalf("缺少待投记录键")
	}
	if members := zMembers(t, mr, callbackPendingKey); len(members) != 1 || members[0] != "evt-1" {
		t.Fatalf("待投索引异常: %v", members)
	}
}

// TestSaveCallbackKeepsMonitorOnFailure 验证写入失败时监控键保持不变，由下发侧超时兜底。
func TestSaveCallbackKeepsMonitorOnFailure(t *testing.T) {
	st, mr := newOutboxStore(t)
	ctx := context.Background()
	const monitorKey = "0862813083763345:response_12345"
	mr.Set(monitorKey, "1")
	mr.SetError("LOADING Redis is loading the dataset in memory")

	if _, err := st.SaveCallback(ctx, testRecord("evt-1"), monitorKey, time.Hour, testMaxPending); err == nil {
		t.Fatalf("Redis 报错时应返回错误")
	}
	mr.SetError("")
	if !mr.Exists(monitorKey) {
		t.Fatalf("写入失败时不得删除开机监控键")
	}
	if mr.Exists(callbackJobKey("evt-1")) {
		t.Fatalf("写入失败时不得留下半条待投记录")
	}
	if members := zMembers(t, mr, callbackPendingKey); len(members) != 0 {
		t.Fatalf("写入失败时不得写入待投索引: %v", members)
	}
}

// TestSaveCallbackQueueFull 验证待投数量达到上限时拒绝新记录，并保留其开机监控键。
func TestSaveCallbackQueueFull(t *testing.T) {
	st, mr := newOutboxStore(t)
	ctx := context.Background()
	const monitorKey = "0862813083763345:response_12345"
	mr.Set(monitorKey, "1")

	if _, err := st.SaveCallback(ctx, testRecord("evt-1"), "", time.Hour, 1); err != nil {
		t.Fatalf("首条写入失败: %v", err)
	}
	res, err := st.SaveCallback(ctx, testRecord("evt-2"), monitorKey, time.Hour, 1)
	if err != nil {
		t.Fatalf("队列满不应返回 Redis 错误: %v", err)
	}
	if res != CallbackQueueFull {
		t.Fatalf("队列满结果异常: %v", res)
	}
	if !mr.Exists(monitorKey) {
		t.Fatalf("队列满时不得删除开机监控键")
	}
	if members := zMembers(t, mr, callbackPendingKey); len(members) != 1 {
		t.Fatalf("队列满时不应写入新记录: %v", members)
	}
}

// TestSaveCallbackDeduplicates 验证重复事件不会重复排队，完成后的去重窗口内也不会再次写入。
func TestSaveCallbackDeduplicates(t *testing.T) {
	st, _ := newOutboxStore(t)
	ctx := context.Background()

	if _, err := st.SaveCallback(ctx, testRecord("evt-1"), "", time.Hour, testMaxPending); err != nil {
		t.Fatalf("首次写入失败: %v", err)
	}
	res, err := st.SaveCallback(ctx, testRecord("evt-1"), "", time.Hour, testMaxPending)
	if err != nil {
		t.Fatalf("重复写入失败: %v", err)
	}
	if res != CallbackAlreadyPending {
		t.Fatalf("重复写入结果应为 CallbackAlreadyPending，实际=%v", res)
	}

	if err := st.CompleteCallback(ctx, "evt-1", "", time.Hour); err != nil {
		t.Fatalf("完成记录失败: %v", err)
	}
	res, err = st.SaveCallback(ctx, testRecord("evt-1"), "", time.Hour, testMaxPending)
	if err != nil {
		t.Fatalf("完成后重复写入失败: %v", err)
	}
	if res != CallbackAlreadyDelivered {
		t.Fatalf("完成后重复写入结果应为 CallbackAlreadyDelivered，实际=%v", res)
	}
}

// TestCompleteCallbackClearsQueue 验证成功投递后删除记录、清空索引并保留去重标记。
func TestCompleteCallbackClearsQueue(t *testing.T) {
	st, mr := newOutboxStore(t)
	ctx := context.Background()

	if _, err := st.SaveCallback(ctx, testRecord("evt-1"), "", time.Hour, testMaxPending); err != nil {
		t.Fatalf("写入失败: %v", err)
	}
	if err := st.CompleteCallback(ctx, "evt-1", "", time.Hour); err != nil {
		t.Fatalf("完成失败: %v", err)
	}
	if mr.Exists(callbackJobKey("evt-1")) {
		t.Fatalf("完成后应删除记录键")
	}
	if members := zMembers(t, mr, callbackPendingKey); len(members) != 0 {
		t.Fatalf("完成后应清空待投索引: %v", members)
	}
	if !mr.Exists(callbackDoneKey("evt-1")) {
		t.Fatalf("完成后应保留去重标记")
	}
}

// TestClaimCallbacksRespectsLease 验证同一记录在租约有效期内只被一个调用方认领，租约过期后可再次认领。
func TestClaimCallbacksRespectsLease(t *testing.T) {
	st, mr := newOutboxStore(t)
	ctx := context.Background()

	if _, err := st.SaveCallback(ctx, testRecord("evt-1"), "", time.Hour, testMaxPending); err != nil {
		t.Fatalf("写入失败: %v", err)
	}
	records, err := st.ClaimCallbacks(ctx, time.Now(), 10, 30*time.Second, "owner-a")
	if err != nil {
		t.Fatalf("首次认领失败: %v", err)
	}
	if len(records) != 1 || records[0].EventID != "evt-1" || records[0].Body == "" {
		t.Fatalf("首次认领结果异常: %+v", records)
	}

	records, err = st.ClaimCallbacks(ctx, time.Now(), 10, 30*time.Second, "owner-b")
	if err != nil {
		t.Fatalf("二次认领失败: %v", err)
	}
	if len(records) != 0 {
		t.Fatalf("租约有效期内不应重复认领: %+v", records)
	}

	mr.FastForward(31 * time.Second)
	records, err = st.ClaimCallbacks(ctx, time.Now(), 10, 30*time.Second, "owner-b")
	if err != nil {
		t.Fatalf("租约过期后认领失败: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("租约过期后应可再次认领: %+v", records)
	}
	if err := st.CompleteCallback(ctx, "evt-1", "owner-a", time.Hour); err != nil || !mr.Exists(callbackJobKey("evt-1")) {
		t.Fatalf("过期租约不得清除新投递: %v", err)
	}
}

// TestRetryCallbackMovesDueTime 验证失败回写保留记录内容、累计尝试次数并推迟到期时间。
func TestRetryCallbackMovesDueTime(t *testing.T) {
	st, mr := newOutboxStore(t)
	ctx := context.Background()

	if _, err := st.SaveCallback(ctx, testRecord("evt-1"), "", time.Hour, testMaxPending); err != nil {
		t.Fatalf("写入失败: %v", err)
	}
	records, err := st.ClaimCallbacks(ctx, time.Now(), 10, time.Minute, "owner")
	if err != nil || len(records) != 1 {
		t.Fatalf("认领失败: records=%+v err=%v", records, err)
	}
	rec := records[0]
	rec.Attempts++
	rec.LastError = "HTTP 500"
	nextAt := time.Now().Add(time.Minute)
	if err := st.RetryCallback(ctx, rec, nextAt, time.Hour); err != nil {
		t.Fatalf("回写重试失败: %v", err)
	}

	got, err := st.loadCallback(ctx, "evt-1")
	if err != nil {
		t.Fatalf("读取重试记录失败: %v", err)
	}
	if got.Attempts != 1 || got.LastError != "HTTP 500" {
		t.Fatalf("重试字段异常: %+v", got)
	}
	if score, err := mr.ZScore(callbackPendingKey, "evt-1"); err != nil || score < float64(nextAt.UnixMilli())-1 {
		t.Fatalf("到期时间未推迟: score=%v err=%v", score, err)
	}
	if records, err := st.ClaimCallbacks(ctx, time.Now(), 10, time.Minute, "owner"); err != nil || len(records) != 0 {
		t.Fatalf("未到期记录不应被认领: records=%+v err=%v", records, err)
	}
}

// TestDeadLetterCallbackMovesOutOfQueue 验证超过尝试上限的记录移出待投队列并进入死信索引。
func TestDeadLetterCallbackMovesOutOfQueue(t *testing.T) {
	st, mr := newOutboxStore(t)
	ctx := context.Background()

	if _, err := st.SaveCallback(ctx, testRecord("evt-1"), "", time.Hour, testMaxPending); err != nil {
		t.Fatalf("写入失败: %v", err)
	}
	if err := st.DeadLetterCallback(ctx, testRecord("evt-1"), time.Now(), time.Hour); err != nil {
		t.Fatalf("转入死信失败: %v", err)
	}
	if members := zMembers(t, mr, callbackPendingKey); len(members) != 0 {
		t.Fatalf("死信记录应移出待投索引: %v", members)
	}
	if members := zMembers(t, mr, callbackDeadKey); len(members) != 1 || members[0] != "evt-1" {
		t.Fatalf("死信索引异常: %v", members)
	}
}

// TestClaimCallbacksDropsOrphanIndex 验证记录内容缺失时清理孤立索引，避免反复认领空记录。
func TestClaimCallbacksDropsOrphanIndex(t *testing.T) {
	st, mr := newOutboxStore(t)
	ctx := context.Background()
	mr.ZAdd(callbackPendingKey, float64(time.Now().Add(-time.Minute).UnixMilli()), "evt-orphan")

	records, err := st.ClaimCallbacks(ctx, time.Now(), 10, time.Minute, "owner")
	if err == nil {
		t.Fatalf("孤立索引应返回可记录的读取错误")
	}
	if len(records) != 0 {
		t.Fatalf("孤立索引不应产生可投递记录: %+v", records)
	}
	if members := zMembers(t, mr, callbackPendingKey); len(members) != 0 {
		t.Fatalf("孤立索引应被清理: %v", members)
	}
}
