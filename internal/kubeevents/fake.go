package kubeevents

import "context"

type Fake struct {
	RunFn func(ctx context.Context) error
}

func (f Fake) Run(ctx context.Context) error {
	if f.RunFn == nil {
		return nil
	}
	return f.RunFn(ctx)
}
