package tools_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datafocal/datafocal/internal/query/lang"
	"github.com/datafocal/datafocal/internal/query/lang/logql"
	"github.com/datafocal/datafocal/internal/query/plan"
	"github.com/datafocal/datafocal/internal/query/scan"
	"github.com/datafocal/datafocal/internal/query/series"
	"github.com/datafocal/datafocal/internal/query/tools"
	"github.com/datafocal/datafocal/internal/segment"
)

// TestQueryArithmetic reads each side of a query's arithmetic and combines their series by
// group: a group one count lacks is zero, one series of every row applies to each group,
// and a number to each bin.
func TestQueryArithmetic(t *testing.T) {
	dir, store, cat := newCorpus(t)
	start := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	var events []segment.Record
	// /a serves four requests, one failing; /b serves two, none failing.
	for i, r := range []struct{ route, status string }{
		{"/a", "200"}, {"/a", "500"}, {"/a", "200"}, {"/a", "200"}, {"/b", "200"}, {"/b", "200"},
	} {
		events = append(events, segment.LogRecord(start.Add(time.Duration(i)*time.Second), "info",
			"request served", map[string]string{"kind": "request", "route": r.route, "status": r.status, "bytes": "50"}))
	}
	writeSegment(t, store, cat, "api", events)
	cat, rd := uncachedReaders(dir)
	planner, scanner := plan.New(plan.Deps{Catalog: cat, Reader: rd}), scan.New(rd, plan.Derived{})
	ts := tools.New(tools.Deps{Catalog: cat, Series: series.New(planner, scanner), Planner: planner, Scanner: scanner,
		Languages: lang.Registry{"logql": logql.New()}})

	for _, tc := range []struct {
		q    string
		want map[string]float64
	}{
		{`1 - count_over_time({status="500"}[all]) by (route) / count_over_time({kind="request"}[all]) by (route)`,
			map[string]float64{"/a": 0.75, "/b": 1}},
		{`count_over_time({kind="request"}[all]) by (route) / sum(count_over_time({kind="request"}[all]))`,
			map[string]float64{"/a": 4.0 / 6, "/b": 2.0 / 6}},
		{`sum(sum_over_time({kind="request"} | unwrap bytes [all])) / 60`, map[string]float64{"": 5}},
		{`avg_over_time({status="500"} | unwrap bytes [all]) by (route) * 2`, map[string]float64{"/a": 100}},
		{`count_over_time({kind="request"}[all]) by (route) / 1 > 3`, map[string]float64{"/a": 4}},
		{`sum(count_over_time({status="500"}[all])) / sum(count_over_time({kind="request"}[all]))`, map[string]float64{"": 1.0 / 6}},
		{`count_over_time({kind="request"}[all]) by (route) / count_over_time({status="500"}[all]) by (route)`, map[string]float64{"/a": 4}},
	} {
		t.Run(tc.q, func(t *testing.T) {
			env, err := ts.Query(context.Background(), tools.QueryRequest{Q: tc.q, Time: window(start, start.Add(time.Minute))})
			require.NoError(t, err)
			assert.Equal(t, "arithmetic", env.Data.Call.Tool)
			var got tools.AggregateResponse
			require.NoError(t, json.Unmarshal(env.Data.Result, &got))
			values := map[string]float64{}
			for _, s := range got.Series {
				require.Len(t, s.Values, 1)
				require.NotNil(t, s.Values[0])
				values[s.Key] = *s.Values[0]
			}
			assert.InDeltaMapValues(t, tc.want, values, 1e-9)
			assert.Positive(t, env.Meta.Cost.Segments)
		})
	}
}
