// 本文件测试本地 UDP 中转白名单的 fail-closed 行为。
package udp

import (
	"net"
	"net/netip"
	"testing"
)

func TestRelayAllowlistFailClosed(t *testing.T) {
	// 验证显式配置全非法白名单时 fail-closed（绝不退回放行 127.0.0.1）
	s := &Server{hasAllowList: true, allowIPs: map[netip.Addr]struct{}{}}
	if s.isRelaySourceAllowed(net.IPv4(127, 0, 0, 1)) {
		t.Fatal("显式配置非法白名单时不应放行 127.0.0.1")
	}
}
