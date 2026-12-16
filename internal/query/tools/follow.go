package tools

import (
	"slices"
	"time"

	"github.com/datafocal/datafocal/internal/query"
	"github.com/datafocal/datafocal/internal/query/plan"
	"github.com/datafocal/datafocal/internal/selector"
	"github.com/datafocal/datafocal/internal/value"
)

// followWhere is where parsed for a follow to match each line against, refused as a search
// refuses it. The tail is always now, so a text match needs no time range.
func followWhere(where []selector.Predicate) ([]selector.ParsedPredicate, error) {
	now := time.Now()
	if _, err := plan.Compile(where, selector.Window{From: now, To: now}); err != nil {
		return nil, query.Invalidf("search_logs follow: %v", err)
	}
	return selector.ParsePredicates(where), nil
}

// kept is the lines of lines that satisfy every predicate of where, as a scanned row would.
func kept(lines []LogLine, where []selector.ParsedPredicate) []LogLine {
	if len(where) == 0 {
		return lines
	}
	var out []LogLine
	for _, l := range lines {
		if !slices.ContainsFunc(where, func(p selector.ParsedPredicate) bool { return !l.matches(p) }) {
			out = append(out, l)
		}
	}
	return out
}

// matches reports whether l satisfies p, or any of a group's alternatives.
func (l LogLine) matches(p selector.ParsedPredicate) bool {
	if len(p.Any) > 0 {
		return slices.ContainsFunc(p.Any, l.matches)
	}
	if elems, list := l.lists[p.Field]; list {
		return p.MatchesList(elems)
	}
	v, ok := l.field(p.Field)
	return p.Matches(v, ok)
}

// field is l's value of the field name, and whether l has it.
func (l LogLine) field(name string) (string, bool) {
	switch name {
	case "level":
		return l.Level, true
	case "message":
		return l.Message, true
	case "pattern_id":
		return l.PatternID, l.PatternID != ""
	case "service":
		return l.Service, l.Service != ""
	}
	v, ok := l.Attributes[name]
	return v, ok
}

// elements is a list value's elements as text.
func elements(typ value.Type, v value.Value) []string {
	out := make([]string, len(v.List))
	for i, e := range v.List {
		out[i] = value.Format(typ.Scalar(), e)
	}
	return out
}
