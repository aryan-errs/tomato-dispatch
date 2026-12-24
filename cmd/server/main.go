package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aryan-errs/tomato-dispatch/internal/config"
	"github.com/aryan-errs/tomato-dispatch/internal/dispatch"
	"github.com/aryan-errs/tomato-dispatch/internal/platform"
	"github.com/aryan-errs/tomato-dispatch/internal/riders"
	"github.com/aryan-errs/tomato-dispatch/internal/server"
	"github.com/aryan-errs/tomato-dispatch/internal/support"
	"github.com/aryan-errs/tomato-dispatch/migrations"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := platform.NewPostgres(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := platform.Migrate(ctx, db, migrations.FS); err != nil {
		return err
	}

	rdb, err := platform.NewRedis(ctx, cfg.RedisURL)
	if err != nil {
		return err
	}
	defer rdb.Close()

	riderStore := riders.NewStore(rdb, db, cfg.RiderOfflineTTL)
	dispatcher := dispatch.New(db, rdb, riderStore, cfg.OfferTTL)
	deps := server.Deps{Config: cfg, DB: db, Redis: rdb, Riders: riderStore, Dispatch: dispatcher,
		Support: support.New(db, riderStore, cfg.AnthropicAPIKey, cfg.AnthropicModel)}

	go riderStore.RunSweeper(ctx, 5*time.Second)
	go func() {
		if err := dispatcher.Run(ctx, cfg.DispatchWorkers); err != nil {
			slog.Error("dispatcher stopped", "err", err)
			stop()
		}
	}()

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           server.NewRouter(deps),
		ReadHeaderTimeout: 10 * time.Second,
		// No WriteTimeout: SSE tracking streams stay open.
	}
	errCh := make(chan error, 1)
	go func() {
		slog.Info("listening", "addr", cfg.Addr, "eval_enabled", cfg.EvalEnabled, "ai_support", cfg.AnthropicAPIKey != "")
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		slog.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	}
	return nil
}
