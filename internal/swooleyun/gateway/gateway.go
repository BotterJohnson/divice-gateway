// 本文件组装 swooleyun 的 HTTP 服务、UDP 发送器、OTA 管理器并处理优雅关停。
package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"time"

	"gateway-szld/internal/geo2"
	"gateway-szld/internal/swooleyun/api"
	"gateway-szld/internal/swooleyun/httpclient"
	"gateway-szld/internal/swooleyun/ota"
	"gateway-szld/internal/swooleyun/store"
	"gateway-szld/internal/swooleyun/udp"
)

// Run 启动 swooleyun HTTP 8082 服务，并在 ctx 取消时按顺序优雅关停：
// 停收新 HTTP 请求 -> 排空在途请求 -> 取消/排空异步超时回调与 OTA 任务 -> 关闭 UDP socket。
func Run(ctx context.Context, cfg Config, st *store.Store, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}

	sender, err := udp.NewSender(udp.SenderConfig{
		BindAddr:    cfg.UDPBindAddr,
		RelayHost:   cfg.RelayHost,
		RelayPort:   cfg.RelayPort,
		RelaySecret: cfg.RelaySecret,
		MessageAddr: cfg.MessageAddr,
	})
	if err != nil {
		return err
	}
	defer sender.Close()

	httpCli := httpclient.New(httpclient.Config{
		Logger:             logger,
		LocalLoopbackHosts: cfg.LocalLoopbackHosts,
		MaxFirmwareBytes:   cfg.OTAMaxFWBytes,
	})

	otaMgr, err := ota.NewManager(ota.Config{
		MaxWorkers:   cfg.OTAMaxWorkers,
		ChunkTimeout: cfg.OTAChunkTimeout,
	}, st, sender, httpCli, logger)
	if err != nil {
		return err
	}

	// 新定位只允许交给中继。配置不完备或专用日志不可用时，保留旧业务继续服务。
	if cfg.Geo2.Enabled && !sender.UseRelay() {
		cfg.Geo2.Enabled = false
		logger.Error("geo2.relay_required")
	}
	geoLog, err := cfg.openGeo2Log()
	if err != nil {
		cfg.Geo2.Enabled = false
		logger.Error("geo2.log_unavailable")
	}
	if geoLog != nil {
		geoLog.TokenDir = cfg.Geo2.TokenDir
		geoLog.SetSecrets(cfg.Geo2.CommandToken)
	}
	cfg.Geo2.Logger = geoLog
	// 启动失败和正常关停均在请求及后台任务结束后刷盘。
	defer func() {
		if err := geoLog.Close(); err != nil {
			logger.Error("geo2.log_close_failed")
		}
	}()
	handler := api.NewHandler(api.HandlerConfig{
		Geo2:                cfg.Geo2,
		SyncWaitTimeout:     cfg.SyncWaitTimeout,
		StopWaitTimeout:     cfg.StopWaitTimeout,
		CheckUpgradeTimeout: cfg.CheckUpgradeWait,
		StartCallbackDelay:  cfg.StartCallbackDelay,
		PollInterval:        cfg.PollInterval,
		MaxStartWatchers:    cfg.MaxStartWatchers,
	}, st, sender, httpCli, otaMgr, logger)

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.NewHTTPHandler(handler, logger),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second, // 覆盖 check_upgrade 最长 20 秒同步等待
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	// 监听与主协程的关停流程并行，启动失败经 errCh 上报。
	go func() {
		startup := logger.With("http_addr", cfg.HTTPAddr)
		if sender.UseRelay() {
			startup = startup.With("udp_mode", "relay", "relay_host", cfg.RelayHost, "relay_port", cfg.RelayPort)
		} else {
			startup = startup.With("udp_mode", "direct", "udp_bind_addr", cfg.UDPBindAddr)
		}
		startup.Info("swooleyun.started",
			"message_addr", cfg.MessageAddr,
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		closeCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()

		_ = handler.Close(closeCtx)
		_ = otaMgr.Close(closeCtx)
		return err
	case <-ctx.Done():
	}

	logger.Info("swooleyun.stopping")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	var shutdownErr error
	if err := srv.Shutdown(shutdownCtx); err != nil {
		shutdownErr = fmt.Errorf("关闭 HTTP 服务超时: %w", err)
	}
	if err := handler.Close(shutdownCtx); err != nil && shutdownErr == nil {
		shutdownErr = fmt.Errorf("排空 start 超时监控失败: %w", err)
	}
	if err := otaMgr.Close(shutdownCtx); err != nil && shutdownErr == nil {
		shutdownErr = fmt.Errorf("排空 OTA 升级任务失败: %w", err)
	}

	logger.Info("swooleyun.stopped", "error", shutdownErr)
	return shutdownErr
}

// openGeo2Log 禁止把敏感报文退回标准错误或写进当前工作目录。
func (cfg Config) openGeo2Log() (*geo2.Logger, error) {
	if !cfg.Geo2.Enabled {
		return nil, nil
	}
	if cfg.LogDir == "" {
		return nil, errors.New("定位下发需要独立文件日志目录")
	}
	return geo2.NewLogger(filepath.Join(cfg.LogDir, "geo2"), cfg.LogRetentionDays)
}
