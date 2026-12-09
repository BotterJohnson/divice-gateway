// 本文件封装 WebSocket 和 UDP 共用的 gnet 引擎启停流程。
package gateway

import (
	"context"

	"github.com/panjf2000/gnet/v2"
)

type engineLifecycle struct {
	gnet.EventHandler
	engine gnet.Engine
	ready  chan struct{}
}

// OnBoot 记录已启动的监听服务，并通知退出流程可以访问 gnet 引擎。
func (l *engineLifecycle) OnBoot(engine gnet.Engine) gnet.Action {
	l.engine = engine
	close(l.ready) //引擎已经启动了，通知main 可以接受数据了
	return l.EventHandler.OnBoot(engine)
}

// stopEngine 等待监听器就绪或启动失败，再等待该引擎完全退出。
func (l *engineLifecycle) stopEngine(done <-chan error) error {
	if done == nil {
		return nil
	}
	select {
	case <-l.ready:
	case err := <-done:
		return err
	}
	// 如果引擎已经自行关闭，运行结果仍由 done 提供。
	_ = l.engine.Stop(context.Background())
	return <-done
}

// stopWebSocket 等待启动结果，然后关闭引擎和存量连接。
func (s *engineLifecycle) stopWebSocket(done <-chan error) error {
	return s.stopEngine(done)
}
