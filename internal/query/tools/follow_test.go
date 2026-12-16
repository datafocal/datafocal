package tools

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datafocal/datafocal/internal/query"
	"github.com/datafocal/datafocal/internal/selector"
)

// TestFollowKeepsTheLinesWhereMatches matches a tailed line as a scan matches its row: by its
// fixed fields and attributes, a list by its elements, a group by any alternative, and an
// absent field only by = "".
func TestFollowKeepsTheLinesWhereMatches(t *testing.T) {
	riveter := LogLine{Level: "warn", Message: "R01 NOK: head proud", Service: "door-018",
		Attributes: map[string]string{"riveter": "door-018-SPR1", "force_kn": "41.5", "codes": `["SPR-207","SPR-219"]`},
		lists:      map[string][]string{"codes": {"SPR-207", "SPR-219"}}}
	other := LogLine{Level: "info", Message: "booth ok", Service: "paint-ec", Attributes: map[string]string{"booth": "ec1"}}
	lines := []LogLine{riveter, other}
	p := func(field string, op selector.Op, value string) selector.Predicate {
		return selector.Predicate{Field: field, Op: op, Value: value}
	}
	for _, c := range []struct {
		name  string
		where []selector.Predicate
		want  []LogLine
	}{
		{"no where keeps every line", nil, lines},
		{"service", []selector.Predicate{p("service", selector.OpEq, "door-018")}, []LogLine{riveter}},
		{"attribute", []selector.Predicate{p("riveter", selector.OpEq, "door-018-SPR1")}, []LogLine{riveter}},
		{"every predicate", []selector.Predicate{p("level", selector.OpEq, "warn"), p("service", selector.OpEq, "paint-ec")}, nil},
		{"number order", []selector.Predicate{p("force_kn", selector.OpGt, "9")}, []LogLine{riveter}},
		{"text match", []selector.Predicate{p("message", selector.OpMatch, "NOK")}, []LogLine{riveter}},
		{"regex", []selector.Predicate{p("booth", selector.OpRegex, "^ec")}, []LogLine{other}},
		{"list element", []selector.Predicate{p("codes", selector.OpEq, "SPR-219")}, []LogLine{riveter}},
		{"absent field is only = \"\"", []selector.Predicate{p("riveter", selector.OpEq, "")}, []LogLine{other}},
		{"exists", []selector.Predicate{{Field: "booth", Op: selector.OpExists}}, []LogLine{other}},
		{"any alternative", []selector.Predicate{{Any: []selector.Predicate{
			p("service", selector.OpEq, "paint-ec"), p("riveter", selector.OpEq, "door-018-SPR1")}}}, lines},
	} {
		t.Run(c.name, func(t *testing.T) {
			where, err := followWhere(c.where)
			require.NoError(t, err)
			assert.Equal(t, c.want, kept(lines, where))
		})
	}
}

// TestFollowRefusesWhatASearchRefuses refuses a predicate a search would, before it streams.
func TestFollowRefusesWhatASearchRefuses(t *testing.T) {
	_, err := followWhere([]selector.Predicate{{Field: "service", Op: "near", Value: "x"}})
	var invalid *query.InvalidRequestError
	require.ErrorAs(t, err, &invalid)
}

// TestSearchLogsRefusesAFollowItCannotStream: a search_logs call reaching the tool with
// follow, as an MCP call does, refuses rather than answering a search in its place.
func TestSearchLogsRefusesAFollowItCannotStream(t *testing.T) {
	_, err := toolSet{}.SearchLogs(t.Context(), SearchRequest{Follow: true})
	var invalid *query.InvalidRequestError
	require.True(t, errors.As(err, &invalid), "%v", err)
	assert.Contains(t, err.Error(), "/v1/search_logs/follow")
}
