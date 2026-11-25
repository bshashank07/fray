// Command api runs the Fray HTTP API.
//
// Environment:
//
//	DATABASE_URL  PostgreSQL connection URL (required)
//	FRAY_ADDR     listen address (default "127.0.0.1:8080", this machine only;
//	              set e.g. ":8080" to listen on all interfaces)
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"fray/internal/api"
	"fray/internal/store"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("api exited", "err", err)
		os.Exit(1)
	}
}

// defaultAddr listens on loopback only. Wider exposure requires setting
// FRAY_ADDR explicitly.
const defaultAddr = "127.0.0.1:8080"

func listenAddr() string {
	if addr := os.Getenv("FRAY_ADDR"); addr != "" {
		return addr
	}
	return defaultAddr
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	addr := listenAddr()

	pool, err := store.Open(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		return err
	}

	srv := api.NewServer(addr, api.New(store.New(pool), log), api.DefaultLimits)

	errc := make(chan error, 1)
	go func() {
		log.Info("api listening", "addr", addr)
		errc <- srv.ListenAndServe()
	}()

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}

	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}
