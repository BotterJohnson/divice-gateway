package ota

import "strings"

// Geo2InFlight 只读已有升级席位，从预检到清理结束都视为忙。旧升级入口保留机号原始大小写，
// 定位入口使用大写机号，比较时不得漏掉同一硬件。锁只保护内存查询，不跨 Redis 或中继调用。
func (m *Manager) Geo2InFlight(mac string) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, busy := m.inFlight[mac]; busy {
		return true
	}
	if strings.ContainsAny(mac, "ABCDEF") {
		for key := range m.inFlight {
			if strings.EqualFold(key, mac) {
				return true
			}
		}
	}
	return false
}
