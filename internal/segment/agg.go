package segment

import (
	"cmp"
	"context"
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

// BuildAgg streams row groups from rd into per-minute partials for loc/footer. Returns nil
// when footer has no eligible dimensions or grouped cardinality exceeds totalRows/4 so
// high-cardinality hours keep the row path.
func BuildAgg(ctx context.Context, rd Reader, loc ObjectLocation, footer Footer, totalRows int) (*AggPartials, error) {
	if totalRows <= 0 {
		return nil, nil
	}
	dims, nums := aggColumnsFromFooter(footer)
	if len(dims) == 0 {
		return nil, nil
	}
	dimIdx, numIdx := indexMap(dims), indexMap(nums)
	dimVals := make([]string, len(dims))
	byKey, maxGroups := map[string]*aggGroupAcc{}, totalRows/4
	for g := range footer.RowGroups {
		records, _, err := rd.RowGroupRecords(ctx, loc, footer, g)
		if err != nil {
			return nil, err
		}
		for _, r := range records {
			if !foldAggRecord(r, dimIdx, numIdx, dimVals, byKey, maxGroups) {
				return nil, nil
			}
		}
	}
	if len(byKey) == 0 {
		return nil, nil
	}
	return &AggPartials{Dimensions: dims, Numeric: nums, Groups: finalizeAggGroups(byKey)}, nil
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
