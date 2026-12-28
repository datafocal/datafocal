package series_test

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datafocal/datafocal/internal/catalog"
	"github.com/datafocal/datafocal/internal/collector"
	"github.com/datafocal/datafocal/internal/compact"
	"github.com/datafocal/datafocal/internal/query"
	"github.com/datafocal/datafocal/internal/query/plan"
	"github.com/datafocal/datafocal/internal/query/scan"
	"github.com/datafocal/datafocal/internal/query/series"
	"github.com/datafocal/datafocal/internal/segment"
	"github.com/datafocal/datafocal/internal/selector"
	"github.com/datafocal/datafocal/internal/storage"
	"github.com/datafocal/datafocal/internal/value"
)

func TestAggPartialsMatchRowScan(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 10, 1, 10, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	store := storage.NewFS(dir)
	cat := catalog.New(store, "acme")

	// Write two raw segments in hour 10 (merged by compactor with .agg) and one open
	// segment in hour 11 (unmerged, read from rows).
	writeHour := func(start time.Time, count int, offset int) {
		cfg := collector.DefaultConfig()
		cfg.Tenant = "acme"
		cfg.Stream = collector.StreamConfig{Service: "agent"}
		cfg.FlushInterval = 1 << 40
		cfg.FlushBytes = 1 << 40
		cfg.MaxRows = 1 << 30
		c, err := collector.New(cfg, collector.Dependencies{Store: store, CatalogWriter: cat})
		require.NoError(t, err)
		models := []string{"sonnet", "haiku"}
		rng := rand.New(rand.NewSource(int64(offset + 1))) //nolint:gosec // deterministic test fixture
		for i := range count {
			ts := start.Add(time.Duration(i) * 30 * time.Minute / time.Duration(count))
			rec := segment.Record{
				Timestamp: ts,
				Columns: []segment.Column{
					{Name: segment.ColService, Type: value.TypeString, Value: value.Value{String: "agent"}},
					{Name: segment.ColLevel, Type: value.TypeString, Value: value.Value{String: "info"}},
					{Name: segment.ColMessage, Type: value.TypeString, Value: value.Value{String: fmt.Sprintf("turn %d completed", offset+i)}},
					{Name: "model", Type: value.TypeString, Value: value.Value{String: models[i%len(models)]}},
					{Name: "input_tokens", Type: value.TypeInt, Value: value.Value{Int: int64(100 + rng.Intn(100000))}},
					{Name: "cpu_seconds", Type: value.TypeFloat, Value: value.Value{Float: float64(offset+i)*0.5 + rng.Float64()*100}},
					{Name: "trace_id", Type: value.TypeString, Value: value.Value{String: fmt.Sprintf("trace-%06d", offset+i)}},
				},
			}
			_, err := c.Collect(ctx, rec)
			require.NoError(t, err)
		}
		_, err = c.Flush(ctx)
		require.NoError(t, err)
	}

	writeHour(base, 25000, 0)
	writeHour(base.Add(30*time.Minute), 25000, 25000)
	writeHour(base.Add(time.Hour), 600, 50000)

	rd := segment.NewReader(store)
	comp := compact.NewWithConfig(cat, catalog.NewSnapshotter(cat, catalog.SnapshotConfig{}), rd, store, compact.Config{Tenant: "acme"})
	require.NoError(t, comp.Run(ctx, time.Now().Add(time.Hour)))

	ver, err := cat.Version(ctx)
	require.NoError(t, err)
	descs, err := cat.Prune(ctx, ver, selector.Resolved{})
	require.NoError(t, err)

	var mergedCount, aggCount int
	descsNoAgg := make([]segment.Descriptor, len(descs))
	for i, d := range descs {
		if len(d.Supersedes) > 0 {
			mergedCount++
		}
		if d.Agg.Key != "" {
			aggCount++
		}
		d.Agg = segment.ObjectLocation{}
		descsNoAgg[i] = d
	}
	require.Equal(t, 1, mergedCount, "hour 10 must be merged")
	require.Equal(t, 1, aggCount, "merged hour must carry .agg")

	hour10 := selector.Window{From: base, To: base.Add(time.Hour)}
	bothHours := selector.Window{From: base, To: base.Add(2 * time.Hour)}
	bins5m := series.Bins{From: base, To: base.Add(time.Hour), Width: 5 * time.Minute}
	bins5mBoth := series.Bins{From: base, To: base.Add(2 * time.Hour), Width: 5 * time.Minute}
	bins30s := series.Bins{From: base, To: base.Add(time.Hour), Width: 30 * time.Second}

	tests := []struct {
		name        string
		req         series.Request
		wantAggSegs int64
		checkRatio  bool
	}{
		{
			name: "count by service",
			req: series.Request{
				Version: ver, Window: hour10, Bins: bins5m,
				Measure: series.Measure{Kind: series.KindCount}, GroupBy: segment.ColService,
			},
			wantAggSegs: 1,
		},
		{
			name: "sum input_tokens by model",
			req: series.Request{
				Version: ver, Window: hour10, Bins: bins5m,
				Measure: series.Measure{Kind: series.KindSum, Field: "input_tokens"}, GroupBy: "model",
			},
			wantAggSegs: 1, checkRatio: true,
		},
		{
			name: "max input_tokens by model",
			req: series.Request{
				Version: ver, Window: hour10, Bins: bins5m,
				Measure: series.Measure{Kind: series.KindMax, Field: "input_tokens"}, GroupBy: "model",
			},
			wantAggSegs: 1, checkRatio: true,
		},
		{
			name: "first and last with exists where",
			req: series.Request{
				Version: ver, Window: hour10, Bins: bins5m,
				GroupBy: "model",
				Measures: []series.FilteredMeasure{
					{Measure: series.Measure{Kind: series.KindFirst, Field: "cpu_seconds"}, Where: []selector.Predicate{{Field: "cpu_seconds", Op: selector.OpExists}}},
					{Measure: series.Measure{Kind: series.KindLast, Field: "cpu_seconds"}, Where: []selector.Predicate{{Field: "cpu_seconds", Op: selector.OpExists}}},
				},
			},
			wantAggSegs: 1, checkRatio: true,
		},
		{
			name: "merged hour plus open hour",
			req: series.Request{
				Version: ver, Window: bothHours, Bins: bins5mBoth,
				Measure: series.Measure{Kind: series.KindSum, Field: "input_tokens"}, GroupBy: "model",
			},
			wantAggSegs: 1,
		},
		{
			name: "fallback non-dimension predicate",
			req: series.Request{
				Version: ver, Window: hour10, Bins: bins5m,
				Selector: selector.Resolved{Where: []selector.Predicate{{Field: "message", Op: selector.OpMatch, Value: "turn"}}},
				Measure:  series.Measure{Kind: series.KindSum, Field: "input_tokens"}, GroupBy: "model",
			},
			wantAggSegs: 0,
		},
		{
			name: "fallback p95 measure",
			req: series.Request{
				Version: ver, Window: hour10, Bins: bins5m,
				Measure: series.Measure{Kind: series.KindQuantile, Field: "input_tokens", Quantile: 0.95}, GroupBy: "model",
			},
			wantAggSegs: 0,
		},
		{
			name: "fallback 30s bin",
			req: series.Request{
				Version: ver, Window: hour10, Bins: bins30s,
				Measure: series.Measure{Kind: series.KindSum, Field: "input_tokens"}, GroupBy: "model",
			},
			wantAggSegs: 0,
		},
	}

	run := func(req series.Request, segs []segment.Descriptor) (series.Result, int64) {
		r := series.New(plan.New(plan.Deps{Catalog: cat, Reader: segment.NewReader(store)}), scan.New(segment.NewReader(store), plan.Derived{}))
		cctx, call := query.WithCall(ctx)
		req.Segments = segs
		res, err := r.Read(cctx, req)
		require.NoError(t, err)
		return res, call.AggSegments.Load()
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			inWindow := func(all []segment.Descriptor) []segment.Descriptor {
				var out []segment.Descriptor
				for _, d := range all {
					if d.TimeRange.Max.After(tc.req.Window.From) && d.TimeRange.Min.Before(tc.req.Window.To) {
						out = append(out, d)
					}
				}
				return out
			}
			gotAgg, used := run(tc.req, inWindow(descs))
			gotRows, _ := run(tc.req, inWindow(descsNoAgg))
			assert.Equal(t, tc.wantAggSegs, used)
			assertValuesClose(t, gotRows.Values, gotAgg.Values)
			require.Len(t, gotAgg.Measures, len(gotRows.Measures))
			for i := range gotRows.Measures {
				assertValuesClose(t, gotRows.Measures[i].Values, gotAgg.Measures[i].Values)
			}
			if tc.checkRatio && gotRows.Cost.BytesRead > 0 {
				assert.LessOrEqual(t, gotAgg.Cost.BytesRead, gotRows.Cost.BytesRead/10,
					"agg bytes (%d) should be at most 10%% of row scan bytes (%d)", gotAgg.Cost.BytesRead, gotRows.Cost.BytesRead)
			}
		})
	}
}

func assertValuesClose(t *testing.T, want, got series.Values) {
	t.Helper()
	require.Len(t, got, len(want))
	for k, wBins := range want {
		gBins := got[k]
		require.Len(t, gBins, len(wBins), "key %q", k)
		for b, wv := range wBins {
			gv := gBins[b]
			tol := max(1e-9*math.Abs(wv), 1e-12)
			assert.InDelta(t, wv, gv, tol, "key %q bin %d", k, b)
		}
	}
}
