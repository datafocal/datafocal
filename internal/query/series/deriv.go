package series

import "github.com/datafocal/datafocal/internal/query/scan"

// regression is the sums a least-squares line through a bin's values needs, each value's
// time in seconds from the bin's first.
type regression struct {
	n, t, x, tt, tx float64
	origin          int64
}

// binSlopes folds each (key, bin)'s values into the regression its slope reads.
type binSlopes struct {
	binKey
	field  string
	length string
	sums   map[string]map[int64]*regression
}

func (m binSlopes) observe(r scan.Row) error {
	m.eachValue(r, m.field, m.length, func(key string, bin int64, text string) {
		v, finite := parseFinite(text)
		if !finite {
			return
		}
		if m.sums[key] == nil {
			m.sums[key] = map[int64]*regression{}
		}
		g := m.sums[key][bin]
		if g == nil {
			g = &regression{origin: r.Time.UnixNano()}
			m.sums[key][bin] = g
		}
		t := float64(r.Time.UnixNano()-g.origin) / 1e9
		g.n++
		g.t += t
		g.x += v
		g.tt += t * t
		g.tx += t * v
	})
	return nil
}

// result is each bin's slope, per second; a bin of one time has none.
func (m binSlopes) result() Result {
	values := Values{}
	for key, bins := range m.sums {
		for bin, g := range bins {
			if d := g.n*g.tt - g.t*g.t; d > 0 {
				addTo(values, key, bin, (g.n*g.tx-g.t*g.x)/d)
			}
		}
	}
	return Result{Values: values}
}
