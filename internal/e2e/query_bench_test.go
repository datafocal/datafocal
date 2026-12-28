package e2e

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/datafocal/datafocal/internal/catalog"
	"github.com/datafocal/datafocal/internal/collector"
	"github.com/datafocal/datafocal/internal/identity"
	"github.com/datafocal/datafocal/internal/logformat"
	"github.com/datafocal/datafocal/internal/pattern"
	"github.com/datafocal/datafocal/internal/querier"
	"github.com/datafocal/datafocal/internal/query"
	"github.com/datafocal/datafocal/internal/query/plan"
	"github.com/datafocal/datafocal/internal/query/tools"
	"github.com/datafocal/datafocal/internal/seedcorpus"
	"github.com/datafocal/datafocal/internal/segment"
	"github.com/datafocal/datafocal/internal/selector"
	"github.com/datafocal/datafocal/internal/storage"
	"github.com/datafocal/datafocal/internal/summary"
)

var (
	queryCopies = flag.Int("query.copies", 5, "hour-apart copies of the seeded logs BenchmarkQuery queries")
	queryCache  = flag.String("query.cache", "", "optional directory caching built benchmark corpora across runs")
)

// BenchmarkQuery runs the query archetypes warm through the querier's HTTP handler on the
// fs store, grouped by data shape so -bench=BenchmarkQuery/<shape> builds and times only
// the shape being tuned.
func BenchmarkQuery(b *testing.B) {
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(prev) })

	b.Run("default", func(b *testing.B) {
		dir := b.TempDir()
		corpus := collectCorpus(b, dir, *queryCopies)
		benchArchetypes(b, storage.NewFS(filepath.Join(dir, "store")), Archetypes(corpus), false)
	})
	for _, s := range perfBenchShapes() {
		b.Run(string(s.scenario), func(b *testing.B) {
			store := cachedScenarioStore(b, s.scenario)
			benchArchetypes(b, store, s.archetypes, s.allowRefusal)
			if s.cold != nil {
				benchColdArchetype(b, store, *s.cold)
			}
		})
	}
}

type perfBenchShape struct {
	scenario     seedcorpus.Scenario
	archetypes   []Archetype
	cold         *Archetype
	allowRefusal bool
}

func perfBenchShapes() []perfBenchShape {
	return []perfBenchShape{
		{scenario: seedcorpus.ScenarioWide, archetypes: wideArchetypes()},
		{scenario: seedcorpus.ScenarioWideValues, archetypes: wideValuesArchetypes()},
		{scenario: seedcorpus.ScenarioWideEnums, archetypes: wideEnumsArchetypes()},
		{scenario: seedcorpus.ScenarioAgentHost, archetypes: agentHostArchetypes()},
		{scenario: seedcorpus.ScenarioManyServices, archetypes: manyServicesArchetypes(), cold: manyServicesColdArchetype()},
		{scenario: seedcorpus.ScenarioMultiDay, archetypes: multiDayArchetypes(), allowRefusal: true},
	}
}

func cachedScenarioStore(b *testing.B, scenario seedcorpus.Scenario) storage.Store {
	b.Helper()
	if *queryCache == "" {
		dir := b.TempDir()
		_, err := seedcorpus.Build(context.Background(), dir, scenario)
		require.NoError(b, err)
		return storage.NewFS(dir)
	}
	dir := filepath.Join(*queryCache, string(scenario))
	ready := filepath.Join(dir, ".ready")
	if _, err := os.Stat(ready); err == nil {
		return storage.NewFS(dir)
	}
	require.NoError(b, os.RemoveAll(dir))
	_, err := seedcorpus.Build(context.Background(), dir, scenario)
	require.NoError(b, err)
	require.NoError(b, os.WriteFile(ready, []byte("ok\n"), 0o644))
	return storage.NewFS(dir)
}

func openBenchQuerier(b *testing.B, store storage.Store) querier.App {
	b.Helper()
	derived, err := plan.NewDerived(querier.DefaultDerived())
	require.NoError(b, err)
	app := querier.Open(querier.Options{
		Catalog: catalog.New(store, tenant),
		Store:   store,
		Summary: &summary.Config{},
		Derived: derived,
	})
	require.NoError(b, app.Refresh(context.Background()))
	return app
}

func benchArchetypes(b *testing.B, store storage.Store, archetypes []Archetype, allowRefusal bool) {
	tl := openBenchQuerier(b, store).Tools()
	ctx := context.Background()
	for _, a := range archetypes {
		b.Run(a.Name, func(b *testing.B) {
			b.ReportAllocs()
			var meta query.Meta
			var refused float64
			for b.Loop() {
				m, err := runBenchTool(ctx, tl, a)
				if err != nil {
					if !allowRefusal {
						require.NoErrorf(b, err, "%s refused", a.Tool)
					}
					if refused == 0 {
						b.Logf("refused: %v", err)
					}
					refused = 1
					continue
				}
				meta = m
			}
			b.ReportMetric(float64(meta.Cost.GETs), "GETs/op")
			b.ReportMetric(float64(meta.Tokens), "tokens/op")
			b.ReportMetric(float64(meta.Cost.BytesRead), "bytes-read/op")
			if allowRefusal {
				b.ReportMetric(refused, "refused/op")
			}
		})
	}
}

func benchColdArchetype(b *testing.B, store storage.Store, a Archetype) {
	ctx := context.Background()
	b.Run(a.Name, func(b *testing.B) {
		b.ReportAllocs()
		var meta query.Meta
		for range b.N {
			b.StopTimer()
			tl := openBenchQuerier(b, store).Tools()
			b.StartTimer()
			m, err := runBenchTool(ctx, tl, a)
			b.StopTimer()
			require.NoErrorf(b, err, "%s refused", a.Tool)
			meta = m
		}
		b.ReportMetric(float64(meta.Cost.GETs), "GETs/op")
		b.ReportMetric(float64(meta.Cost.BytesRead), "bytes-read/op")
	})
}

func runBenchTool(ctx context.Context, tl tools.Tools, a Archetype) (query.Meta, error) {
	switch req := a.Request.(type) {
	case tools.SearchRequest:
		env, err := tl.SearchLogs(ctx, req)
		return env.Meta, err
	case tools.AggregateRequest:
		env, err := tl.Aggregate(ctx, req)
		return env.Meta, err
	case tools.RCAWalkRequest:
		env, err := tl.RCAWalk(ctx, req)
		return env.Meta, err
	case tools.FieldsRequest:
		env, err := tl.RankFields(ctx, req)
		return env.Meta, err
	case tools.QueryRequest:
		env, err := tl.Query(ctx, req)
		return env.Meta, err
	case tools.FindAnomaliesRequest:
		if a.Tool == "overview" {
			env, err := tl.Overview(ctx, req)
			return env.Meta, err
		}
		env, err := tl.FindAnomalies(ctx, req)
		return env.Meta, err
	case tools.ExplainSpikeRequest:
		if a.Tool == "focus" {
			env, err := tl.Focus(ctx, req)
			return env.Meta, err
		}
		env, err := tl.ExplainSpike(ctx, req)
		return env.Meta, err
	case tools.PatternsRequest:
		env, err := tl.Patterns(ctx, req)
		return env.Meta, err
	case tools.ResourceUsageRequest:
		env, err := tl.ResourceUsage(ctx, req)
		return env.Meta, err
	case tools.ServiceGraphRequest:
		env, err := tl.ServiceGraph(ctx, req)
		return env.Meta, err
	default:
		return query.Meta{}, fmt.Errorf("unsupported bench request %T", a.Request)
	}
}

// wideArchetypes is a rank_fields, an aggregate and a query over the whole wide scenario,
// the calls whose memory followed its column count rather than its values.
func wideArchetypes() []Archetype {
	start := seedcorpus.WideStart()
	all := selector.TimeSpec{From: rfc3339(start), To: rfc3339(start.Add(seedcorpus.WideSegments * 10 * time.Second))}
	return []Archetype{
		{"wide rank_fields: every field", "rank_fields", tools.FieldsRequest{Selector: selector.Selector{Time: all}}},
		{"wide aggregate: count by service, 1m bins", selector.StageAggregate, tools.AggregateRequest{
			Selector: selector.Selector{Time: all}, Measure: "count", GroupBy: segment.ColService, Bins: "1m",
		}},
		{"wide query: every line", "query", tools.QueryRequest{Q: `{service="agent"}`, Time: all}},
	}
}

func wideValuesArchetypes() []Archetype {
	start := seedcorpus.PerfStart()
	all := selector.TimeSpec{From: rfc3339(start), To: rfc3339(start.Add(time.Hour))}
	return []Archetype{
		{"find_anomalies 1h", "find_anomalies", tools.FindAnomaliesRequest{Selector: selector.Selector{Time: all}}},
	}
}

func wideEnumsArchetypes() []Archetype {
	start := seedcorpus.PerfStart()
	all := selector.TimeSpec{From: rfc3339(start), To: rfc3339(start.Add(30 * time.Minute))}
	slice := []selector.Predicate{{Field: segment.ColPatternID, Op: selector.OpEq, Value: seedcorpus.WideEnumsPattern()}}
	return []Archetype{
		{"explain_spike 30m real pattern", "explain_spike", tools.ExplainSpikeRequest{
			Selector: selector.Selector{Time: all}, Slice: slice,
		}},
		{"focus 30m real pattern", "focus", tools.FocusRequest{
			Selector: selector.Selector{Time: all}, Slice: slice,
		}},
	}
}

func agentHostArchetypes() []Archetype {
	start := seedcorpus.PerfStart()
	all := selector.TimeSpec{From: rfc3339(start), To: rfc3339(start.Add(6 * time.Hour))}
	claude := selector.Selector{Time: all, Where: []selector.Predicate{{Field: segment.ColService, Op: selector.OpEq, Value: "claude"}}}
	return []Archetype{
		{"aggregate count by service 5m", selector.StageAggregate, tools.AggregateRequest{
			Selector: selector.Selector{Time: all}, Measure: "count", GroupBy: segment.ColService, Bins: "5m",
		}},
		{"aggregate sum input_tokens by model 5m", selector.StageAggregate, tools.AggregateRequest{
			Selector: claude, Measure: "sum:input_tokens", GroupBy: "model", Bins: "5m",
		}},
		{"aggregate sum cost_usd by model 5m", selector.StageAggregate, tools.AggregateRequest{
			Selector: claude, Measure: "sum:cost_usd", GroupBy: "model", Bins: "5m",
		}},
		{"list_patterns 6h", "list_patterns", tools.PatternsRequest{
			Selector: selector.Selector{Time: all}, Limit: 50,
		}},
		{"resource_usage 6h", "resource_usage", tools.ResourceUsageRequest{
			Selector: selector.Selector{Time: all}, GroupBy: "container", Bins: "5m",
		}},
	}
}

func manyServicesArchetypes() []Archetype {
	start := seedcorpus.PerfStart()
	all := selector.TimeSpec{From: rfc3339(start), To: rfc3339(start.Add(time.Hour))}
	return []Archetype{
		{"service_graph warm 1h", "service_graph", tools.ServiceGraphRequest{Selector: selector.Selector{Time: all}}},
	}
}

func manyServicesColdArchetype() *Archetype {
	start := seedcorpus.PerfStart()
	all := selector.TimeSpec{From: rfc3339(start), To: rfc3339(start.Add(time.Hour))}
	return &Archetype{
		Name:    "service_graph cold 1h",
		Tool:    "service_graph",
		Request: tools.ServiceGraphRequest{Selector: selector.Selector{Time: all}},
	}
}

func multiDayArchetypes() []Archetype {
	end := seedcorpus.PerfStart().Add(seedcorpus.MultiDaySpan)
	w24h := selector.TimeSpec{From: rfc3339(end.Add(-24 * time.Hour)), To: rfc3339(end)}
	w7d := selector.TimeSpec{From: rfc3339(end.Add(-7 * 24 * time.Hour)), To: rfc3339(end)}
	w30d := selector.TimeSpec{From: rfc3339(seedcorpus.PerfStart()), To: rfc3339(end)}
	agentWhere := []selector.Predicate{{Field: segment.ColService, Op: selector.OpEq, Value: "agent"}}
	return []Archetype{
		{"overview 24h", "overview", tools.OverviewRequest{Selector: selector.Selector{Time: w24h}}},
		{"overview 7d", "overview", tools.OverviewRequest{Selector: selector.Selector{Time: w7d}}},
		{"overview 30d", "overview", tools.OverviewRequest{Selector: selector.Selector{Time: w30d}}},
		{"aggregate count by service 24h 1h", selector.StageAggregate, tools.AggregateRequest{
			Selector: selector.Selector{Time: w24h}, Measure: "count", GroupBy: segment.ColService, Bins: "1h",
		}},
		{"aggregate count by service 7d 1h", selector.StageAggregate, tools.AggregateRequest{
			Selector: selector.Selector{Time: w7d}, Measure: "count", GroupBy: segment.ColService, Bins: "1h",
		}},
		{"aggregate count by service 30d 1d", selector.StageAggregate, tools.AggregateRequest{
			Selector: selector.Selector{Time: w30d}, Measure: "count", GroupBy: segment.ColService, Bins: "1d",
		}},
		{"aggregate sum input_tokens by model 30d 1d", selector.StageAggregate, tools.AggregateRequest{
			Selector: selector.Selector{Time: w30d, Where: agentWhere}, Measure: "sum:input_tokens", GroupBy: "model", Bins: "1d",
		}},
		{"list_patterns 30d", "list_patterns", tools.PatternsRequest{
			Selector: selector.Selector{Time: w30d}, Limit: 50,
		}},
		{"find_anomalies 30d", "find_anomalies", tools.FindAnomaliesRequest{
			Selector: selector.Selector{Time: w30d},
		}},
	}
}

// collectCorpus collects copies of the seeded logs, ending at the last whole hour as the
// stack benchmark's do, into dir's fs store, taking a thousand lines from each file in
// turn so segments mix services as a collector tailing them all writes them.
func collectCorpus(b testing.TB, dir string, copies int) Corpus {
	b.Helper()
	start, _ := seedcorpus.IncidentWindow()
	end := time.Now().UTC().Truncate(time.Hour)
	shift := end.Add(-time.Duration(copies) * time.Hour).Sub(start)
	logs := filepath.Join(dir, "logs")
	_, err := seedcorpus.WriteLogs(logs, seedcorpus.ScenarioAll, copies, shift)
	require.NoError(b, err)

	store := storage.NewFS(filepath.Join(dir, "store"))
	cfg := collector.DefaultConfig()
	cfg.Tenant = tenant
	c, err := collector.New(cfg, collector.Dependencies{Store: store, CatalogWriter: catalog.New(store, tenant)})
	require.NoError(b, err)
	resolver := identity.New("bench-node")
	paths, err := filepath.Glob(filepath.Join(logs, "*.log"))
	require.NoError(b, err)
	corpus := Corpus{Start: start.Add(shift), Copies: copies}
	ctx := context.Background()
	files := make([]*bufio.Scanner, len(paths))
	parsers := make([]logformat.Parser, len(paths))
	for i, path := range paths {
		f, err := os.Open(path)
		require.NoError(b, err)
		b.Cleanup(func() { _ = f.Close() }) // read only
		files[i] = bufio.NewScanner(f)
		parsers[i], err = logformat.New(logformat.Config{Format: "json"})
		require.NoError(b, err)
	}
	for more := true; more; {
		more = false
		for i, f := range files {
			for n := 0; n < 1000 && f.Scan(); n++ {
				more = true
				r, ok := parsers[i].Parse(f.Text())
				require.True(b, ok, "a seeded line is one JSON record")
				noteQueryInputs(&corpus, r)
				_, err := c.Collect(ctx, resolver.Resolve(paths[i], r))
				require.NoError(b, err)
			}
			require.NoError(b, f.Err())
		}
	}
	_, err = c.Flush(ctx)
	require.NoError(b, err)
	return corpus
}

// noteQueryInputs takes the corpus's first gateway trace_id and its symptom's pattern
// from the records as they pass.
func noteQueryInputs(c *Corpus, r segment.Record) {
	values := map[string]string{}
	for _, col := range r.Columns {
		values[col.Name] = col.Value.String
	}
	if c.TraceID == "" && values[segment.ColService] == "gateway" && values[segment.ColTraceID] != "" {
		c.TraceID = values[segment.ColTraceID]
	}
	if msg := values[segment.ColMessage]; c.SymptomPattern == "" && strings.HasPrefix(msg, "slow query ") {
		c.SymptomPattern = pattern.ID(pattern.Mask(msg))
	}
}
