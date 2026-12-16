package series

import (
	"context"
	"slices"

	"github.com/datafocal/datafocal/internal/selector"
)

// avg divides a field's sum by the count of the rows holding it per (key, bin), each read as
// its own measure is, from the summary where it can be; a bin no row holding the field fell
// in is absent rather than 0.
func (r reader) avg(ctx context.Context, req Request) (Result, error) {
	sum := req
	sum.Measure = Measure{Kind: KindSum, Field: req.Measure.Field, Length: req.Measure.Length}
	total, err := r.Read(ctx, sum)
	if err != nil {
		return Result{Cost: total.Cost}, err
	}
	count := req
	count.Measure = Measure{Kind: KindCount}
	// Cloned so the field's presence never leaks into the caller's selector.
	count.Selector.Where = append(slices.Clone(req.Selector.Where), selector.Predicate{Field: req.Measure.Field, Op: selector.OpExists})
	rows, err := r.Read(ctx, count)
	cost := addCost(total.Cost, rows.Cost)
	if err != nil {
		return Result{Cost: cost}, err
	}
	values := Values{}
	for key, byBin := range rows.Values {
		for b, n := range byBin {
			if n != 0 {
				addTo(values, key, b, total.Values[key][b]/n)
			}
		}
	}
	return Result{
		Values: values, Cost: cost, Coverage: min(total.Coverage, rows.Coverage),
		Approx: total.Approx || rows.Approx, Multiplied: total.Multiplied || rows.Multiplied,
	}, nil
}
