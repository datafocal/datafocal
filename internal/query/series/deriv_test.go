package series

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datafocal/datafocal/internal/catalog"
	"github.com/datafocal/datafocal/internal/query/plan"
	"github.com/datafocal/datafocal/internal/query/scan"
	"github.com/datafocal/datafocal/internal/segment"
	"github.com/datafocal/datafocal/internal/selector"
)

// A deriv is the slope per second of the least-squares line through each group's values in
// a bin, where a bin with values at one time has none.
func TestReadDeriv(t *testing.T) {
	seg := segment.Descriptor{ID: "s1", TimeRange: segment.TimeRange{Min: t0, Max: t0.Add(2 * time.Minute)},
		ZoneMaps: map[string]segment.ZoneMap{"heap_mb": {}, "host": {}}}
	rows := slices.Concat(
		rowsAt(&seg, map[string]string{"host": "a", "heap_mb": "10"}, 0),
		rowsAt(&seg, map[string]string{"host": "a", "heap_mb": "13"}, 10*time.Second),
		rowsAt(&seg, map[string]string{"host": "a", "heap_mb": "14"}, 20*time.Second),
		rowsAt(&seg, map[string]string{"host": "b", "heap_mb": "40"}, time.Minute),
	)
	scanner := scan.Fake{ScanFn: func(plan.Plan, scan.Query) scan.Canned { return scan.Canned{Rows: rows} }}
	planner := plan.Fake{SegmentsFn: func(catalog.Version, selector.Resolved) ([]segment.Descriptor, error) {
		return []segment.Descriptor{seg}, nil
	}}
	req := request()
	req.Selector.Where = nil
	req.Measure = Measure{Kind: KindDeriv, Field: "heap_mb"}
	req.GroupBy = "host"

	got, err := New(planner, scanner).Read(context.Background(), req)
	require.NoError(t, err)
	require.Contains(t, got.Values, "a")
	assert.InDelta(t, 0.2, got.Values["a"][b0], 1e-9)
	assert.NotContains(t, got.Values, "b")
}
