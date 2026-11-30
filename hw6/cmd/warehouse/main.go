package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"
	"warehouse/internal/warehouse"
)

func run(ctx context.Context) error {
	mode := warehouse.Env("MODE", "consumer")
	if mode == "monitor" {
		return warehouse.Monitor(ctx)
	}
	var schemas *warehouse.Schemas
	for ctx.Err() == nil {
		var err error
		schemas, err = warehouse.OpenSchemas(ctx)
		if err == nil {
			break
		}
		slog.Warn("schema registry", "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if mode == "producer" {
		return warehouse.Producer(ctx, schemas)
	}
	store, err := warehouse.OpenStore()
	if err != nil {
		return err
	}
	defer store.DB.Close()
	if err := store.Migrate(); err != nil {
		return err
	}
	return warehouse.Consumer(ctx, schemas, store)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && ctx.Err() == nil {
		slog.Error("warehouse", "error", err)
		os.Exit(1)
	}
}
