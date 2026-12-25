package udp

import "testing"

// TestLocationCoalesce 打开定位后仅合并相同坐标的完整心跳，保持 A→B→A 的顺序。
func TestLocationCoalesce(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		s := newDeviceScheduler(0, true, nil, nil, nil)
		s.preserveLocations = enabled
		for i, lng := range []string{"113.123456", "113.123456", "113.123457", "113.123456"} {
			task := testExtendedHeartbeatTask(i, 128)
			copy(task.data[41:55], "23.123456")
			copy(task.data[55:69], lng)
			if !s.Enqueue(t.Context(), "dev", task) {
				t.Fatal("入队失败")
			}
		}
		want := int64(1)
		if enabled {
			want = 3
		}
		if s.PendingBytes() != want*estimateTaskBytes(make([]byte, 128)) {
			t.Fatalf("enabled=%t pending=%d", enabled, s.PendingBytes())
		}
		s.Close()
	}
}
