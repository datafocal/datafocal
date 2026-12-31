package segment

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/datafocal/datafocal/internal/value"
)

// AggMaxDimCard is the most distinct values a column may hold in an hour to be kept as a
// dimension in its .agg partials.
const AggMaxDimCard = 4096

// AggPartials holds per-minute, per-dimension-tuple aggregate accumulators for a merged hour
// segment so count, rate, sum, min, max, first, last and span skip scanning rows.
type AggPartials struct {
	Dimensions []string   `json:"dims"`
	Numeric    []string   `json:"nums,omitempty"`
	Groups     []AggGroup `json:"groups"`
}

// AggGroup is one (minute, dimension tuple) accumulator.
type AggGroup struct {
	Minute int64    `json:"m"`
	Dims   []string `json:"d"`
	Rows   int64    `json:"r"`
	Nums   []AggNum `json:"n,omitempty"`
}

// AggNum is one numeric column's partial state inside an AggGroup.
type AggNum struct {
	Col      uint16  `json:"c"`
	Count    int64   `json:"n"`
	Sum      float64 `json:"s"`
	Min      float64 `json:"lo"`
	Max      float64 `json:"hi"`
	FirstVal float64 `json:"fv"`
	FirstTS  int64   `json:"ft"`
	LastVal  float64 `json:"lv"`
	LastTS   int64   `json:"lt"`
}

type aggGroupAcc struct {
	minute int64
	dims   []string
	rows   int64
	nums   map[uint16]*AggNum
}

// AggBuilder folds records into per-minute partials one batch (e.g. one row group) at a
// time so the compactor does not materialize an entire merged hour in memory at once.
type AggBuilder struct {
	dims, nums     []string
	dimIdx, numIdx map[string]int
	dimVals        []string
	byKey          map[string]*aggGroupAcc
	maxGroups      int
	overflowed     bool
}

// NewAggBuilder initializes a streaming aggregate builder from footer for a segment of
// totalRows rows; it returns nil when footer carries no eligible dimension columns.
func NewAggBuilder(footer Footer, totalRows int) *AggBuilder {
	if totalRows <= 0 {
		return nil
	}
	dims, nums := aggColumnsFromFooter(footer)
	if len(dims) == 0 {
		return nil
	}
	return &AggBuilder{
		dims:      dims,
		nums:      nums,
		dimIdx:    indexMap(dims),
		numIdx:    indexMap(nums),
		dimVals:   make([]string, len(dims)),
		byKey:     map[string]*aggGroupAcc{},
		maxGroups: totalRows / 4,
	}
}

// Add folds records into the builder, returning false once grouped cardinality exceeds
// totalRows/4 so the caller can stop reading remaining row groups early.
func (b *AggBuilder) Add(records []Record) bool {
	if b == nil || b.overflowed {
		return false
	}
	for _, r := range records {
		if !foldAggRecord(r, b.dimIdx, b.numIdx, b.dimVals, b.byKey, b.maxGroups) {
			b.overflowed = true
			b.byKey = nil
			return false
		}
	}
	return true
}

// Build finalizes the accumulated partials, or returns nil if the builder overflowed or saw no rows.
func (b *AggBuilder) Build() *AggPartials {
	if b == nil || b.overflowed || len(b.byKey) == 0 {
		return nil
	}
	return &AggPartials{Dimensions: b.dims, Numeric: b.nums, Groups: finalizeAggGroups(b.byKey)}
}

// BuildAgg builds per-minute partials from records and their hour footer. Returns nil when
// the grouped cardinality exceeds len(records)/4 so high-cardinality hours keep the row path.
func BuildAgg(records []Record, footer Footer) *AggPartials {
	b := NewAggBuilder(footer, len(records))
	if !b.Add(records) {
		return nil
	}
	return b.Build()
}

func foldAggRecord(r Record, dimIdx, numIdx map[string]int, dimVals []string, byKey map[string]*aggGroupAcc, maxGroups int) bool {
	clear(dimVals)
	for _, col := range r.Columns {
		if idx, ok := dimIdx[col.Name]; ok {
			dimVals[idx] = value.Format(col.Type, col.Value)
		}
	}
	minute := r.Timestamp.UTC().Truncate(time.Minute).UnixMilli()
	key := aggGroupKey(minute, dimVals)
	acc := byKey[key]
	if acc == nil {
		if len(byKey) >= maxGroups {
			return false
		}
		acc = &aggGroupAcc{minute: minute, dims: slices.Clone(dimVals)}
		byKey[key] = acc
	}
	acc.rows++
	foldAggNums(acc, r, numIdx)
	return true
}

func foldAggNums(acc *aggGroupAcc, r Record, numIdx map[string]int) {
	ts := r.Timestamp.UnixNano()
	for _, col := range r.Columns {
		nIdx, ok := numIdx[col.Name]
		if !ok {
			continue
		}
		v, ok := numericRecordVal(col)
		if !ok {
			continue
		}
		if acc.nums == nil {
			acc.nums = map[uint16]*AggNum{}
		}
		foldAggNum(acc.nums, uint16(nIdx), v, ts)
	}
}

func finalizeAggGroups(byKey map[string]*aggGroupAcc) []AggGroup {
	groups := make([]AggGroup, 0, len(byKey))
	for _, acc := range byKey {
		g := AggGroup{Minute: acc.minute, Dims: acc.dims, Rows: acc.rows}
		if len(acc.nums) > 0 {
			g.Nums = make([]AggNum, 0, len(acc.nums))
			for _, k := range slices.Sorted(maps.Keys(acc.nums)) {
				g.Nums = append(g.Nums, *acc.nums[k])
			}
		}
		groups = append(groups, g)
	}
	slices.SortFunc(groups, compareAggGroup)
	return groups
}

func aggColumnsFromFooter(footer Footer) (dims, nums []string) {
	dimSet := map[string]bool{ColService: true, ColHost: true}
	numSet := map[string]bool{}
	for col, zm := range footer.ZoneMaps {
		classifyAggCol(col, zm, footer, dimSet, numSet)
	}
	return slices.Sorted(maps.Keys(dimSet)), slices.Sorted(maps.Keys(numSet))
}

func classifyAggCol(col string, zm ZoneMap, footer Footer, dimSet, numSet map[string]bool) {
	if col == ColMessage || col == ColTimestamp {
		return
	}
	if zm.Type == value.TypeInt || zm.Type == value.TypeFloat {
		numSet[col] = true
		return
	}
	if IsID(col) {
		return
	}
	if _, ok := footer.ValueCounts(col); ok {
		dimSet[col] = true
		return
	}
	if sk := footer.DistinctCounts[col]; sk != nil && sk.Estimate() <= AggMaxDimCard {
		dimSet[col] = true
	}
}

func indexMap(cols []string) map[string]int {
	m := make(map[string]int, len(cols))
	for i, c := range cols {
		m[c] = i
	}
	return m
}

func aggGroupKey(minute int64, dims []string) string {
	var b strings.Builder
	b.WriteString(strconv.FormatInt(minute, 10))
	for _, d := range dims {
		b.WriteByte(0)
		b.WriteString(d)
	}
	return b.String()
}

func numericRecordVal(col Column) (float64, bool) {
	switch col.Type {
	case value.TypeInt:
		return float64(col.Value.Int), true
	case value.TypeFloat:
		return col.Value.Float, true
	case value.TypeString:
		v, err := strconv.ParseFloat(col.Value.String, 64)
		return v, err == nil
	default:
		return 0, false
	}
}

func foldAggNum(nums map[uint16]*AggNum, col uint16, v float64, ts int64) {
	n := nums[col]
	if n == nil {
		nums[col] = &AggNum{
			Col: col, Count: 1, Sum: v, Min: v, Max: v,
			FirstVal: v, FirstTS: ts, LastVal: v, LastTS: ts,
		}
		return
	}
	n.Count++
	n.Sum += v
	if v < n.Min {
		n.Min = v
	}
	if v > n.Max {
		n.Max = v
	}
	if ts < n.FirstTS {
		n.FirstTS, n.FirstVal = ts, v
	}
	if ts >= n.LastTS {
		n.LastTS, n.LastVal = ts, v
	}
}

func compareAggGroup(a, b AggGroup) int {
	if c := cmp.Compare(a.Minute, b.Minute); c != 0 {
		return c
	}
	return slices.Compare(a.Dims, b.Dims)
}

// Encode serializes p as zstd-compressed JSON.
func (p *AggPartials) Encode() ([]byte, error) {
	raw, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("encode agg: %w", err)
	}
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		return nil, fmt.Errorf("encode agg zstd: %w", err)
	}
	defer func() { _ = enc.Close() }()
	return enc.EncodeAll(raw, make([]byte, 0, len(raw)/4)), nil
}

// DecodeAgg decodes a zstd-compressed AggPartials object.
func DecodeAgg(data []byte) (*AggPartials, error) {
	dec, err := zstd.NewReader(nil)
	if err != nil {
		return nil, fmt.Errorf("decode agg zstd: %w", err)
	}
	defer dec.Close()
	raw, err := dec.DecodeAll(data, nil)
	if err != nil {
		return nil, fmt.Errorf("decode agg decompress: %w", err)
	}
	var p AggPartials
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("decode agg json: %w", err)
	}
	return &p, nil
}
