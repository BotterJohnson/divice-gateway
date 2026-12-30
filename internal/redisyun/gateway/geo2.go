package gateway

import (
	"context"

	"gateway-szld/internal/geo2"
	"gateway-szld/internal/redisyun/callback"
	"gateway-szld/internal/redisyun/handler"
	"gateway-szld/internal/redisyun/store"
)

// startGeo2 在 UDP 开始接收之前挂接心跳和应答，返回共用的停机清理函数。
func startGeo2(cfg Config, st *store.Store, hc *handler.Config) (func(context.Context) error, error) {
	if cfg.Geo2URL == "" {
		return nil, nil
	}
	log, err := geo2.NewLogger(cfg.geo2LogPath(), cfg.LogRetentionDays)
	if err != nil {
		return nil, err
	}
	log.TokenDir = cfg.Geo2TokenDir
	log.SetSecrets(cfg.Geo2Token, cfg.LocationToken, cfg.Geo2PayloadKey)
	hc.Geo2Store = st.Geo2Store()
	delivery := callback.NewGeo2(hc.Geo2Store, cfg.Geo2URL, cfg.Geo2Token, log)
	delivery.TokenDir = cfg.Geo2TokenDir
	hc.AcceptGeo2 = delivery.Accept
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	// 等待所有投递协程退出后再关闭日志。
	go func() { delivery.Run(ctx); done <- log.Close() }()
	// 端口绑定失败和正常关停都从这里释放资源。
	return func(drain context.Context) error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-drain.Done():
			return drain.Err()
		}
	}, nil
}
