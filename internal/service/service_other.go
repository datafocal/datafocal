//go:build !windows

// Package service runs a command until it is stopped: by a signal, or by the service manager
// when Windows runs it as a service.
package service

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

// Run calls run with a context that ends on an interrupt or SIGTERM.
func Run(run func(ctx context.Context) error) error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	return run(ctx)
}
