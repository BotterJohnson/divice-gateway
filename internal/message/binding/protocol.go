// 本文件处理终端绑定协议、消息回执和断连后的绑定清理。
package binding

import (
	"context"
	"log/slog"
	"regexp"
	"strings"
	"unicode/utf8"
)

var reverseKeyPattern = regexp.MustCompile(`^message_[1-9][0-9]*$`)

// terminalReply 识别旧协议的 connectinfo 消息，并返回客户端使用的回执。
func (s *Store) Reply(fd uint64, message string) []byte {
	const success = `{"status":"succees"}`
	const failure = `{"status":"error"}`

	rest, bind := strings.CutPrefix(message, "connectinfo")
	if !bind {
		return []byte(success)
	}

	udid := ""
	if len(rest) > 0 {
		// 旧协议跳过前缀后的一个分隔字节。
		udid = rest[1:]
	}
	if udid == "" || !utf8.ValidString(udid) || reverseKeyPattern.MatchString(udid) {
		s.logs.Limited(slog.LevelWarn, "ws.invalid_udid", "fd", fd, "udid", udid)
		return []byte(failure)
	}

	ctx, cancel := context.WithTimeout(context.Background(), redisTimeout) // 最长3秒的操作时间
	defer cancel()
	if err := s.bindTerminal(ctx, fd, udid); err != nil {
		s.logs.Limited(slog.LevelError, "redis.write_binding_failed", "fd", fd, "udid", udid, "error", err)
		return []byte(failure)
	}
	s.logs.Debug("ws.bound", "fd", fd, "udid", udid)
	return []byte(success)
}

// closeTerminal 在连接断开后清理 Redis 绑定并记录结果。
func (s *Store) Close(fd uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), redisTimeout)
	defer cancel()
	udid, err := s.releaseTerminal(ctx, fd)
	if err != nil {
		s.logs.Limited(slog.LevelError, "redis.delete_binding_failed", "fd", fd, "error", err)
	}
	s.logs.Debug("ws.closed", "fd", fd, "udid", udid)
}
