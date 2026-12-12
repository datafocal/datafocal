// Package service runs a command until it is stopped: by a signal, or by the service manager
// when Windows runs it as a service.
package service

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	"golang.org/x/sys/windows/svc"
)

// Run calls run with a context that ends when the service manager stops the service, or on
// an interrupt when the process is not a service.
func Run(run func(ctx context.Context) error) error {
	isService, err := svc.IsWindowsService()
	if err != nil {
		return fmt.Errorf("service: %w", err)
	}
	if !isService {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
		defer cancel()
		return run(ctx)
	}
	h := &handler{run: run}
	if err := svc.Run("", h); err != nil { // a service in its own process needs no name
		return fmt.Errorf("service: %w", err)
	}
	return h.err
}

type handler struct {
	run func(ctx context.Context) error
	err error
}

// Execute reports the service running until run returns, after a stop or on its own.
func (h *handler) Execute(_ []string, requests <-chan svc.ChangeRequest, status chan<- svc.Status) (bool, uint32) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		h.err = h.run(ctx)
		close(done)
	}()
	status <- svc.Status{State: svc.Running, Accepts: svc.AcceptStop | svc.AcceptShutdown}
	for {
		select {
		case <-done:
			if h.err != nil {
				return false, 1 // a failure, which the service's recovery actions restart
			}
			return false, 0
		case r := <-requests:
			switch r.Cmd {
			case svc.Interrogate:
				status <- r.CurrentStatus
			case svc.Stop, svc.Shutdown:
				status <- svc.Status{State: svc.StopPending}
				cancel()
			}
		}
	}
}
