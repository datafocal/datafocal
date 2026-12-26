package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/datafocal/datafocal/internal/catalog"
	"github.com/datafocal/datafocal/internal/collector"
	"github.com/datafocal/datafocal/internal/httpingest"
	"github.com/datafocal/datafocal/internal/ingest"
	"github.com/datafocal/datafocal/internal/kubeevents"
	"github.com/datafocal/datafocal/internal/service"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	if err := run(logger); err != nil {
		logger.Error("run collector", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	if len(os.Args) > 1 && os.Args[1] == "events" {
		return events()
	}
	cfg, err := loadConfig(os.Args[1:])
	if err != nil {
		return fmt.Errorf("load collector config: %w", err)
	}
	store, err := cfg.Open()
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	// Ingest saves its offsets from the cuts and the segments reported later, so the
	// collector can seal a batch while the next one fills.
	cfg.SealInBackground = true
	// Each node's collector commits to a log of its own, so collectors never race to commit.
	host, _ := os.Hostname()
	c, err := collector.New(cfg.Config, collector.Dependencies{
		Store:         store,
		CatalogWriter: catalog.NewWithConfig(store, cfg.Tenant, catalog.Config{Writer: cmp.Or(cfg.Ingest.Host, host)}),
		Logger:        logger,
	})
	if err != nil {
		return fmt.Errorf("create collector: %w", err)
	}
	cfg.Ingest.FlushInterval = cfg.FlushInterval
	cfg.Ingest.PushOnly = !cfg.hasInput(inputFiles)
	in, err := ingest.New(cfg.Ingest, c)
	if err != nil {
		return fmt.Errorf("create ingest: %w", err)
	}
	var httpSrv httpingest.Server
	if cfg.hasInput(inputHTTP) {
		if httpSrv, err = httpingest.New(cfg.HTTP, in.Sink(), logger); err != nil {
			return fmt.Errorf("create http ingest: %w", err)
		}
	}

	logger.Info("collector following sources", "sources", len(cfg.Ingest.Sources), "root", cfg.Root)
	return service.Run(func(ctx context.Context) error {
		if err := runCollector(ctx, in, httpSrv); err != nil {
			return err
		}
		logger.Info("collector stopped", "reason", context.Cause(ctx))
		return nil
	})
}

// runCollector stops the HTTP server before stopping ingest so in-flight HTTP requests
// finish through ingest's pipeline before the final flush.
func runCollector(ctx context.Context, in ingest.Ingest, httpSrv httpingest.Server) error {
	if httpSrv == nil {
		return in.Run(ctx)
	}
	ingestCtx, stopIngest := context.WithCancel(context.Background())
	httpCtx, stopHTTP := context.WithCancel(ctx)
	defer stopHTTP()

	ingestErr := make(chan error, 1)
	go func() {
		err := in.Run(ingestCtx)
		stopHTTP()
		ingestErr <- err
	}()
	httpErr := httpSrv.Run(httpCtx)
	stopIngest()
	return errors.Join(httpErr, <-ingestErr)
}

// events writes the cluster's Events and container states to stdout for the node's
// collector to read, so this pod never loads the catalog.
func events() error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	return kubeevents.New(kubeevents.Config{Out: os.Stdout}).Run(ctx)
}
