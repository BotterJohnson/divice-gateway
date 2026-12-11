// 本文件实现带内存队列与批量缓冲的异步日志写入器，避免磁盘 IO 与控制台输出阻塞业务协程。
// 日志的时间戳、trace_id 与源码行号均已在业务协程的 slog.Record 中捕获完成，异步刷盘不影响链路追踪。
package logutil

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// defaultAsyncQueueSize 是异步日志通道的默认容量（条数），可吸收万级突发日志而不丢弃。
	defaultAsyncQueueSize = 16384
	// defaultAsyncBufSize 是底层 bufio.Writer 的默认缓冲大小（64 KiB），高并发时将多次写合并为少量系统调用。
	defaultAsyncBufSize = 64 << 10
	// defaultAsyncFlushInterval 是周期刷盘兜底间隔，确保有持续流量时日志及时可见。
	defaultAsyncFlushInterval = 200 * time.Millisecond
	// asyncBatchMax 是单轮批量消费的最大条数，防止持续高压下长时间不检查定时刷盘。
	asyncBatchMax = 256
)

// AsyncWriter 将同步的 io.Writer 包装为非阻塞异步批量写入器。
// 业务协程调用 Write 只做一次切片拷贝和无阻塞入队；后台协程通过 bufio.Writer 批量落盘；
// 正常退出调用 Close 会等待队列中所有已入队日志完全刷盘后再返回。
type AsyncWriter struct {
	dst           io.Writer
	flushInterval time.Duration
	bufSize       int

	ch      chan []byte
	mu      sync.RWMutex // Write 持读锁、Close 持写锁，保证绝不会向已关闭通道发送数据。
	closed  bool
	dropped atomic.Int64
	done    chan struct{}
}

// NewAsyncWriter 创建并启动异步日志写入器；非正参数自动回落到默认值。
func NewAsyncWriter(dst io.Writer, queueSize, bufSize int, flushInterval time.Duration) *AsyncWriter {
	if dst == nil {
		dst = io.Discard
	}
	if queueSize <= 0 {
		queueSize = defaultAsyncQueueSize
	}
	if bufSize <= 0 {
		bufSize = defaultAsyncBufSize
	}
	if flushInterval <= 0 {
		flushInterval = defaultAsyncFlushInterval
	}
	w := &AsyncWriter{
		dst:           dst,
		flushInterval: flushInterval,
		bufSize:       bufSize,
		ch:            make(chan []byte, queueSize),
		done:          make(chan struct{}),
	}
	go w.run()
	return w
}

// Write 将单条已格式化的日志异步投递到后台队列，绝不阻塞业务协程。
// 极端洪峰导致队列打满时丢弃本次写入并累计 Dropped 计数，保护业务热路径。
func (w *AsyncWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	// 调用方缓冲区（如 AlignedHandler 的 bytes.Buffer）在返回后可能被回收，必须先拷贝副本。
	buf := bytes.Clone(p)

	w.mu.RLock()
	if w.closed {
		w.mu.RUnlock()
		return 0, io.ErrClosedPipe
	}
	select {
	case w.ch <- buf:
	default:
		w.dropped.Add(1)
	}
	w.mu.RUnlock()
	return len(p), nil
}

// Dropped 返回因异步队列已满而被丢弃的日志条数。
func (w *AsyncWriter) Dropped() int64 {
	return w.dropped.Load()
}

// Close 停止接收新日志，并阻塞等待后台协程将队列内全部日志写入并 Flush 到底层 Writer。
// 支持幂等重复调用。
func (w *AsyncWriter) Close() error {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		close(w.ch)
	}
	w.mu.Unlock()

	<-w.done
	return nil
}

func (w *AsyncWriter) run() {
	defer close(w.done)

	bw := bufio.NewWriterSize(w.dst, w.bufSize)
	ticker := time.NewTicker(w.flushInterval)
	defer ticker.Stop()

	flushDroppedNotice := func() {
		if n := w.dropped.Swap(0); n > 0 {
			_, _ = fmt.Fprintf(bw, "%s | WARN  | -                | internal/logutil/async_writer.go             | log.async_dropped        | dropped=%d\n",
				time.Now().Format(alignedTimeLayout), n)
		}
	}

	for {
		select {
		case line, ok := <-w.ch:
			if !ok {
				flushDroppedNotice()
				_ = bw.Flush()
				return
			}
			_, _ = bw.Write(line)

			// 队列里还有积压时连续批量写入缓冲，显著减少系统调用次数；
			// 队列变空（低流量/单步调试）时立即 Flush，保证终端与日志文件实时可见。
			for i := 1; i < asyncBatchMax; i++ {
				select {
				case next, more := <-w.ch:
					if !more {
						flushDroppedNotice()
						_ = bw.Flush()
						return
					}
					_, _ = bw.Write(next)
				default:
					goto drainedBatch
				}
			}
		drainedBatch:
			flushDroppedNotice()
			if len(w.ch) == 0 || bw.Buffered() >= w.bufSize/2 {
				_ = bw.Flush()
			}

		case <-ticker.C:
			flushDroppedNotice()
			if bw.Buffered() > 0 {
				_ = bw.Flush()
			}
		}
	}
}
