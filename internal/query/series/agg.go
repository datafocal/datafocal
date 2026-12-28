package series

import (
	"context"
	"slices"
	"time"

	"github.com/datafocal/datafocal/internal/query"
	"github.com/datafocal/datafocal/internal/segment"
	"github.com/datafocal/datafocal/internal/selector"
)

// consumeAgg answers every segment in descs carrying .agg partials when req and m are
// eligible, returning the remaining descriptors to scan from rows and the cost billed.
func (r reader) consumeAgg(ctx context.Context, descs []segment.Descriptor, req Request, m measure) ([]segment.Descriptor, query.Cost, error) {
	if !aggEligibleRequest(req, m, r.planner.Derived()) {
		return descs, query.Cost{}, nil
	}
	where := selector.ParsePredicates(req.Selector.Where)
	var cost query.Cost
	rest := make([]segment.Descriptor, 0, len(descs))
	for _, d := range descs {
		if d.Agg.Key == "" || !aggWindowSafe(d, req.Window) {
			rest = append(rest, d)
			continue
		}
		agg, readCost, err := r.planner.Agg(ctx, d.Agg)
		cost = addCost(cost, readCost)
		if err != nil {
			return nil, cost, err
		}
		if agg == nil || !aggSupports(agg, where, m) {
			rest = append(rest, d)
			continue
		}
		if err := foldAgg(agg, req, where, m); err != nil {
			return nil, cost, err
		}
		query.CallOf(ctx).AggSegments.Add(1)
	}
	return rest, cost, nil
}

func aggEligibleRequest(req Request, m measure, derived interface{ Has(string) bool }) bool {
	if req.OrdinalOf != "" {
		return false
	}
	minMs := time.Minute.Milliseconds()
	if req.Bins.Width < time.Minute || req.Bins.Width.Milliseconds()%minMs != 0 || req.Bins.From.UnixMilli()%minMs != 0 {
		return false
	}
	if len(req.Measures) > 0 {
		for _, f := range req.Measures {
			if f.DistinctBy != "" || f.Length != "" || !aggSupportedKind(f.Kind) || derived.Has(f.Field) {
				return false
			}
		}
		return true
	}
	if req.Measure.Length != "" || !aggSupportedKind(req.Measure.Kind) || derived.Has(req.Measure.Field) {
		return false
	}
	_, isTotals := m.(binTotals)
	_, isSeq := m.(*binSequences)
	return isTotals || isSeq
}

func aggSupportedKind(k Kind) bool {
	switch k {
	case KindCount, KindRate, KindSum, KindMin, KindMax, KindFirst, KindLast, KindSpan:
		return true
	default:
		return false
	}
}

func aggWindowSafe(d segment.Descriptor, w selector.Window) bool {
	if w.Contains(d.TimeRange.Min) && w.Contains(d.TimeRange.Max) {
		return true
	}
	minMs := time.Minute.Milliseconds()
	fromOK := w.From.IsZero() || w.From.UnixMilli()%minMs == 0
	toOK := w.To.IsZero() || w.To.UnixMilli()%minMs == 0
	return fromOK && toOK
}

func aggSupports(agg *segment.AggPartials, where []selector.ParsedPredicate, m measure) bool {
	dims := indexCols(agg.Dimensions)
	nums := indexCols(agg.Numeric)
	if !aggPredsCovered(where, dims, nums) {
		return false
	}
	if ms, ok := m.(filteredMeasures); ok {
		for _, wm := range ms.each {
			if !aggPredsCovered(wm.where, dims, nums) || !aggMeasureCovered(wm.measure, dims, nums) {
				return false
			}
		}
		return true
	}
	return aggMeasureCovered(m, dims, nums)
}

func aggMeasureCovered(m measure, dims, nums map[string]int) bool {
	switch v := m.(type) {
	case binTotals:
		if v.matched != nil || !aggGroupCovered(v.column, dims) {
			return false
		}
		return v.field == "" || hasCol(nums, v.field)
	case *binSequences:
		if !aggGroupCovered(v.column, dims) || v.field == segment.ColTimestamp {
			return false
		}
		return hasCol(nums, v.field)
	default:
		return false
	}
}

func aggGroupCovered(col string, dims map[string]int) bool {
	return col == Total || hasCol(dims, col)
}

func aggPredsCovered(preds []selector.ParsedPredicate, dims, nums map[string]int) bool {
	for _, p := range preds {
		if len(p.Any) > 0 {
			if !aggPredsCovered(p.Any, dims, nums) {
				return false
			}
			continue
		}
		if p.Op == selector.OpExists {
			if !hasCol(dims, p.Field) && !hasCol(nums, p.Field) {
				return false
			}
			continue
		}
		if !hasCol(dims, p.Field) {
			return false
		}
	}
	return true
}

func foldAgg(agg *segment.AggPartials, req Request, where []selector.ParsedPredicate, m measure) error {
	dims := indexCols(agg.Dimensions)
	nums := indexCols(agg.Numeric)
	fromMs := req.Window.From.UnixMilli()
	toMs := req.Window.To.UnixMilli()
	for i := range agg.Groups {
		g := &agg.Groups[i]
		if !req.Window.From.IsZero() && g.Minute < fromMs {
			continue
		}
		if !req.Window.To.IsZero() && g.Minute >= toMs {
			continue
		}
		if !aggGroupMatches(g, where, dims, nums) {
			continue
		}
		bin := req.Bins.BinStart(time.UnixMilli(g.Minute))
		if err := applyAggGroup(g, bin, dims, nums, m); err != nil {
			return err
		}
	}
	return nil
}

func applyAggGroup(g *segment.AggGroup, bin int64, dims, nums map[string]int, m measure) error {
	switch v := m.(type) {
	case binTotals:
		applyAggTotals(g, bin, dims, nums, v)
		return nil
	case *binSequences:
		n, ok := aggNumFor(g, nums[v.field])
		if !ok {
			return nil
		}
		return foldAggSequence(v, aggKey(g, v.column, dims), bin, n)
	case filteredMeasures:
		return applyAggFiltered(g, bin, dims, nums, v)
	}
	return nil
}

func applyAggTotals(g *segment.AggGroup, bin int64, dims, nums map[string]int, v binTotals) {
	key := aggKey(g, v.column, dims)
	if v.field == "" {
		addTo(v.all, key, bin, float64(g.Rows))
		return
	}
	if n, ok := aggNumFor(g, nums[v.field]); ok {
		addTo(v.all, key, bin, n.Sum)
	}
}

func applyAggFiltered(g *segment.AggGroup, bin int64, dims, nums map[string]int, v filteredMeasures) error {
	for _, wm := range v.each {
		if !aggGroupMatches(g, wm.where, dims, nums) {
			continue
		}
		if err := applyAggGroup(g, bin, dims, nums, wm.measure); err != nil {
			return err
		}
	}
	return nil
}

func foldAggSequence(v *binSequences, key string, bin int64, n segment.AggNum) error {
	switch v.kind {
	case KindMin:
		return v.keep(key, bin, sample{at: n.FirstTS, num: n.Min, numeric: true})
	case KindMax:
		return v.keep(key, bin, sample{at: n.FirstTS, num: n.Max, numeric: true})
	case KindFirst:
		return v.keep(key, bin, sample{at: n.FirstTS, num: n.FirstVal, numeric: true})
	case KindLast:
		return v.keep(key, bin, sample{at: n.LastTS, num: n.LastVal, numeric: true})
	case KindSpan:
		if err := v.keep(key, bin, sample{at: n.FirstTS, num: n.FirstVal, numeric: true}); err != nil {
			return err
		}
		return v.keep(key, bin, sample{at: n.LastTS, num: n.LastVal, numeric: true})
	}
	return nil
}

func aggGroupMatches(g *segment.AggGroup, preds []selector.ParsedPredicate, dims, nums map[string]int) bool {
	for _, p := range preds {
		if !aggPredMatches(g, p, dims, nums) {
			return false
		}
	}
	return true
}

func aggPredMatches(g *segment.AggGroup, p selector.ParsedPredicate, dims, nums map[string]int) bool {
	if len(p.Any) > 0 {
		return slices.ContainsFunc(p.Any, func(alt selector.ParsedPredicate) bool {
			return aggPredMatches(g, alt, dims, nums)
		})
	}
	if p.Op == selector.OpExists {
		return aggColExists(g, p.Field, dims, nums)
	}
	idx := dims[p.Field]
	val := ""
	if idx < len(g.Dims) {
		val = g.Dims[idx]
	}
	return p.Matches(val, val != "")
}

func aggColExists(g *segment.AggGroup, field string, dims, nums map[string]int) bool {
	if idx, ok := dims[field]; ok {
		return idx < len(g.Dims) && g.Dims[idx] != ""
	}
	if idx, ok := nums[field]; ok {
		_, present := aggNumFor(g, idx)
		return present
	}
	return false
}

func aggKey(g *segment.AggGroup, col string, dims map[string]int) string {
	if col == Total {
		return ""
	}
	if idx, ok := dims[col]; ok && idx < len(g.Dims) {
		return g.Dims[idx]
	}
	return ""
}

func aggNumFor(g *segment.AggGroup, colIdx int) (segment.AggNum, bool) {
	for _, n := range g.Nums {
		if int(n.Col) == colIdx {
			return n, n.Count > 0
		}
	}
	return segment.AggNum{}, false
}

func indexCols(cols []string) map[string]int {
	m := make(map[string]int, len(cols))
	for i, c := range cols {
		m[c] = i
	}
	return m
}

func hasCol(m map[string]int, col string) bool {
	_, ok := m[col]
	return ok
}
