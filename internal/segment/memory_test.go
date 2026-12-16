package segment

import (
	"testing"
	"time"

	"github.com/datafocal/datafocal/internal/value"
)

// MemoryBytes counts each cell's fixed cost, which narrow values' payload leaves out, and a
// column a row sets again replaces its cell rather than adding one.
func TestStatsMemoryBytesCountsCells(t *testing.T) {
	b := NewBuilder(BuilderConfig{Tenant: "t"})
	col := Column{Name: "current_ka", Type: value.TypeFloat, Value: value.Value{Float: 9.96}}
	for range 100 {
		r := Record{Timestamp: time.Unix(1_700_000_000, 0), Columns: []Column{col, col}}
		if err := b.Append(r, ParsedPattern{}); err != nil {
			t.Fatal(err)
		}
	}
	s := b.Stats()
	want := s.EstimatedBytes + 100*cellCost + 100*rowCost
	if s.MemoryBytes != want {
		t.Fatalf("MemoryBytes = %d, want %d", s.MemoryBytes, want)
	}
	if s.MemoryBytes < 8*s.EstimatedBytes {
		t.Fatalf("MemoryBytes %d is not well over the %d payload of narrow values", s.MemoryBytes, s.EstimatedBytes)
	}
}
