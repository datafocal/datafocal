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

// An avg is each group's sum of its field over the rows that hold it, per bin: a row without
// the field counts toward neither, and a bin with no row holding it has no value.
func TestReadAvg(t *testing.T) {
	seg := segment.Descriptor{ID: "s1", TimeRange: segment.TimeRange{Min: t0, Max: t0.Add(2 * time.Minute)},
		ZoneMaps: map[string]segment.ZoneMap{"latency_ms": {}, "host": {}}}
	rows := slices.Concat(
		rowsAt(&seg, map[string]string{"host": "a", "latency_ms": "3"}, 0),
		rowsAt(&seg, map[string]string{"host": "a", "latency_ms": "5"}, 10*time.Second),
		rowsAt(&seg, map[string]string{"host": "a"}, 20*time.Second), // no latency: not in the mean
		rowsAt(&seg, map[string]string{"host": "b", "latency_ms": "4"}, time.Minute),
		rowsAt(&seg, map[string]string{"host": "b"}, 5*time.Second), // b's first bin: no value
	)
	scanner := scan.Fake{ScanFn: func(_ plan.Plan, q scan.Query) scan.Canned {
		// As the store does, keep the rows holding each field the query requires.
		return scan.Canned{Rows: slices.DeleteFunc(slices.Clone(rows), func(r scan.Row) bool {
			for _, p := range q.Where {
				if _, ok := r.Value(p.Field); p.Op == selector.OpExists && !ok {
					return true
				}
			}
			return false
		})}
	}}
	planner := plan.Fake{SegmentsFn: func(catalog.Version, selector.Resolved) ([]segment.Descriptor, error) {
		return []segment.Descriptor{seg}, nil
	}}
	req := request()
	req.Selector.Where = nil
	req.Measure = Measure{Kind: KindAvg, Field: "latency_ms"}
	req.GroupBy = "host"

	got, err := New(planner, scanner).Read(context.Background(), req)
	require.NoError(t, err)
	assert.Equal(t, Values{"a": {b0: 4}, "b": {b1: 4}}, got.Values)
	assert.Equal(t, 1.0, got.Coverage)
}

func TestParseMeasureAvg(t *testing.T) {
	m, err := ParseMeasure("avg:latency_ms")
	require.NoError(t, err)
	assert.Equal(t, Measure{Kind: KindAvg, Field: "latency_ms"}, m)
	_, err = ParseMeasure("avg")
	require.Error(t, err, "an avg names its field")
}
