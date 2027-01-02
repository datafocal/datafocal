package alert

import "context"

// Fake is an Engine whose methods call the matching Fn field; a nil field returns zero values.
type Fake struct {
	EvaluateFn   func() error
	StatusFn     func() (Snapshot, error)
	TestTargetFn func(name string) (TestResult, error)
	MetricsFn    func() Metrics
}

var _ Engine = Fake{}

func (f Fake) Evaluate(context.Context) error {
	if f.EvaluateFn == nil {
		return nil
	}
	return f.EvaluateFn()
}

func (f Fake) Status(context.Context) (Snapshot, error) {
	if f.StatusFn == nil {
		return Snapshot{}, nil
	}
	return f.StatusFn()
}

func (f Fake) TestTarget(_ context.Context, name string) (TestResult, error) {
	if f.TestTargetFn == nil {
		return TestResult{}, nil
	}
	return f.TestTargetFn(name)
}

func (f Fake) Metrics() Metrics {
	if f.MetricsFn == nil {
		return Metrics{}
	}
	return f.MetricsFn()
}
