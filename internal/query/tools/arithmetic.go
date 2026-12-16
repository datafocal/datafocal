package tools

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sync"

	"github.com/datafocal/datafocal/internal/query"
	"github.com/datafocal/datafocal/internal/query/series"
	"github.com/datafocal/datafocal/internal/selector"
)

// arithmeticLimit is the most series each side of arithmetic reads, so that the sides'
// series match by group rather than by which of them each kept.
const arithmeticLimit = 1000

// additive are the measures whose missing group is zero.
var additive = []series.Kind{series.KindCount, series.KindSum, series.KindRate}

// ArithmeticCall is the reads arithmetic made: one aggregate per side that is a query, left
// to right, and the selector of the first, which the records behind the answer start from.
type ArithmeticCall struct {
	Selector selector.Selector  `json:"selector"`
	Calls    []AggregateRequest `json:"calls"`
}

// arithmetic reads each aggregate of q at once, then combines their series bin by bin.
func (t toolSet) arithmetic(ctx context.Context, req QueryRequest, q selector.Query) (ArithmeticCall, query.Envelope[AggregateResponse], error) {
	leaves := q.Leaves()
	call := ArithmeticCall{Calls: make([]AggregateRequest, len(leaves))}
	envs := make([]query.Envelope[AggregateResponse], len(leaves))
	errs := make([]error, len(leaves))
	share := query.ShareMemBudget(ctx, len(leaves))
	var wg sync.WaitGroup
	for i, leaf := range leaves {
		st := leaf.Stage
		call.Calls[i] = AggregateRequest{Selector: selector.Selector{Time: req.Time, Where: leaf.Where}, Measure: st.Measure,
			GroupBy: st.GroupBy, Bins: st.Bins, Limit: arithmeticLimit, Snapshot: req.Snapshot}
		wg.Go(func() { envs[i], errs[i] = t.Aggregate(share, call.Calls[i]) })
	}
	wg.Wait()
	call.Selector = call.Calls[0].Selector
	var env query.Envelope[AggregateResponse]
	for i, e := range envs {
		if errs[i] != nil {
			return call, env, errs[i]
		}
		env.Meta.Cost = addCost(env.Meta.Cost, e.Meta.Cost)
		env.Meta.Approx = env.Meta.Approx || e.Meta.Approx
		env.Meta.Snapshot = e.Meta.Snapshot
	}
	env.Meta.Coverage = 1
	next := 0
	env.Data.Series = compared(q.Binary.Keep, evaluate(q, func() side {
		next++
		m, err := series.ParseMeasure(leaves[next-1].Stage.Measure)
		return side{series: envs[next-1].Data.Series, additive: err == nil && slices.Contains(additive, m.Kind)}
	}))
	return call, env, nil
}

// operand is one side's series, or a number, which applies to every bin. A missing group of
// a side that counts or adds up is zero rather than no value: no rows add up to nothing.
type operand struct {
	series   []Series
	number   *float64
	additive bool
}

// side is what one aggregate of an arithmetic read: its series, and whether it counts or
// adds up.
type side struct {
	series   []Series
	additive bool
}

// evaluate is q's series, taking each aggregate's in turn from read.
func evaluate(q selector.Query, read func() side) []Series {
	return evaluated(q, read).series
}

func evaluated(q selector.Query, read func() side) operand {
	switch {
	case q.Number != nil:
		return operand{number: q.Number}
	case q.Binary == nil:
		got := read()
		return operand{series: got.series, additive: got.additive}
	}
	left := evaluated(q.Binary.Left, read)
	right := evaluated(q.Binary.Right, read)
	if left.number != nil && right.number != nil {
		return operand{number: apply(q.Binary.Op, left.number, right.number)}
	}
	return operand{series: combine(q.Binary.Op, left, right)}
}

// combine applies op to each group either side has, bin by bin, against the other side's
// series of the group, its only series, or its number.
func combine(op string, left, right operand) []Series {
	var out []Series
	for _, key := range groups(left, right) {
		l, lok := left.of(key)
		r, rok := right.of(key)
		if !lok || !rok {
			continue
		}
		shape := l.shape
		if shape.Step == 0 {
			shape = r.shape
		}
		values := make([]*float64, max(len(l.values), len(r.values)))
		for b := range values {
			values[b] = apply(op, l.at(b), r.at(b))
		}
		// A group with no value in any bin, as one divided by a count of nothing, is left out.
		if slices.ContainsFunc(values, func(v *float64) bool { return v != nil }) {
			out = append(out, Series{Key: key, Start: shape.Start, Step: shape.Step, Values: values})
		}
	}
	return out
}

// groups are the keys of left's series then those only right has; one of a side with a
// single series of every row stands for each of the other side's.
func groups(left, right operand) []string {
	var keys []string
	seen := map[string]bool{}
	for _, o := range []operand{left, right} {
		if o.whole() && (left.grouped() || right.grouped()) {
			continue
		}
		for _, s := range o.series {
			if !seen[s.Key] {
				seen[s.Key] = true
				keys = append(keys, s.Key)
			}
		}
	}
	return keys
}

// grouped is whether o is series by group, rather than one of every row or a number.
func (o operand) grouped() bool { return o.number == nil && !o.whole() }

// whole is whether o is one series of every row.
func (o operand) whole() bool { return len(o.series) == 1 && o.series[0].Key == "" }

// source is the values one side gives a group: a number, or a series' bins.
type source struct {
	number *float64
	values []*float64
	shape  Series
	zero   bool
}

func (o operand) of(key string) (source, bool) {
	if o.number != nil {
		return source{number: o.number}, true
	}
	if o.whole() {
		return source{values: o.series[0].Values, shape: o.series[0]}, true
	}
	for _, s := range o.series {
		if s.Key == key {
			return source{values: s.Values, shape: s}, true
		}
	}
	return source{zero: true}, o.additive
}

var zero = 0.0

func (s source) at(b int) *float64 {
	switch {
	case s.number != nil:
		return s.number
	case s.zero:
		return &zero
	case b < len(s.values):
		return s.values[b]
	}
	return nil
}

// compared is out with each bin keep refuses emptied and each series it empties dropped.
func compared(keep *selector.HavingClause, out []Series) []Series {
	if keep == nil {
		return out
	}
	return slices.DeleteFunc(out, func(s Series) bool {
		empty := true
		for b, v := range s.Values {
			if v != nil && !slices.Contains(havingOps[keep.Op], cmp.Compare(*v, keep.Value)) {
				s.Values[b] = nil
			}
			empty = empty && s.Values[b] == nil
		}
		return empty
	})
}

// apply is a op b, or no value when either has none or the answer is not a number.
func apply(op string, a, b *float64) *float64 {
	if a == nil || b == nil {
		return nil
	}
	var v float64
	switch op {
	case selector.OpAdd:
		v = *a + *b
	case selector.OpSub:
		v = *a - *b
	case selector.OpMul:
		v = *a * *b
	case selector.OpDiv:
		v = *a / *b
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	return &v
}
