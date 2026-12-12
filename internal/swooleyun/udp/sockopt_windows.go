//go:build windows

// 本文件在 Windows 平台上为直连模式 UDP socket 设置 SO_REUSEADDR。
package udp

import (
	"syscall"

	"golang.org/x/sys/windows"
)

func setReusePort(network, address string, c syscall.RawConn) error {
	var sockErr error
	err := c.Control(func(fd uintptr) {
		sockErr = windows.SetsockoptInt(windows.Handle(fd), windows.SOL_SOCKET, windows.SO_REUSEADDR, 1)
	})
	if err != nil {
		return err
	}
	return sockErr
}
