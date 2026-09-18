package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dt2/mini-cdc/internal/binlog"
	"github.com/dt2/mini-cdc/internal/checkpoint"
	"github.com/dt2/mini-cdc/internal/config"
	"github.com/dt2/mini-cdc/internal/health"
	"github.com/dt2/mini-cdc/internal/rabbit"
	"github.com/dt2/mini-cdc/internal/watcher"
)

func main() {
	configPath := flag.String("config", "config.yaml", "path to config file")
	flag.Parse()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		ReplaceAttr: func(_ []string, attr slog.Attr) slog.Attr {
			// go-mysql logs its entire BinlogSyncerConfig under this key. The
			// struct contains function fields, which JSON cannot encode, as well
			// as connection credentials that must not be written to the log.
			if attr.Key == "config" {
				return slog.String("config", "redacted")
			}
			return attr
		},
	}))
	slog.SetDefault(logger)
	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Error("load config", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	hs := health.New()
	srv := &http.Server{Addr: cfg.Health.Address, Handler: hs.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		logger.Info("health server started", "address", cfg.Health.Address)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("health server", "error", err)
			stop()
		}
	}()
	pub := rabbit.New(cfg.RabbitMQ)
	defer pub.Close()
	if err := pub.Connect(); err != nil {
		logger.Error("rabbitmq connection failed", "error", err)
	} else {
		hs.Update(func(h *health.State) { h.RabbitConnected = true })
	}
	r := binlog.New(cfg, watcher.New(cfg.Watchers), pub, checkpoint.New(cfg.Checkpoint.File), hs, logger)
	errCh := make(chan error, 1)
	go func() { errCh <- r.Run(ctx) }()
	select {
	case <-ctx.Done():
		logger.Info("shutdown requested")
	case err := <-errCh:
		if err != nil {
			logger.Error("cdc stopped", "error", err)
		}
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	fmt.Println("mini-cdc stopped")
}
