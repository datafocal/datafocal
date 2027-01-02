package catalog

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/datafocal/datafocal/internal/segment"
	"github.com/datafocal/datafocal/internal/storage"
)

// bucketWidth is the span of the store's clock a writer bucket holds.
const bucketWidth = 5 * time.Minute

// listSlack is how far before its last listing a load lists again, past which a commit is put
// again at a later time, so one still in flight when a load listed is read by the next.
const listSlack = time.Minute

// writerKey is a commit's key, ordered within its bucket by when it was put, so a load lists
// only what is new.
func (c *storeCatalog) writerKey(at time.Time, writer string, seq int) string {
	return fmt.Sprintf("%s%s/%013d-%s-%020d.json", c.writers, bucketOf(at), at.UnixMilli(), writer, seq)
}

func bucketOf(t time.Time) string { return t.UTC().Truncate(bucketWidth).Format("20060102T1504") }

// storeNow is the object store's clock where it tells one, whatever this host's clock says.
func (c *storeCatalog) storeNow() time.Time {
	if clock, ok := c.store.(interface{ Now() time.Time }); ok {
		return clock.Now()
	}
	return time.Now()
}

// originOf is the writer and seq of a commit at <writers><bucket>/<ms>-<writer>-<seq>.json, or at
// <writers><bucket>/<writer>/<seq>.json as commits were keyed before.
func (c *storeCatalog) originOf(key string) (origin, bool) {
	parts := strings.Split(strings.TrimPrefix(key, c.writers), "/")
	if len(parts) == 3 {
		seq, err := seqOf(parts[2])
		return origin{Writer: parts[1], Seq: seq}, err == nil
	}
	_, rest, ok := strings.Cut(strings.TrimSuffix(path.Base(key), ".json"), "-")
	i := strings.LastIndex(rest, "-")
	if len(parts) != 2 || !ok || i < 0 {
		return origin{}, false
	}
	seq, err := seqOf(rest[i+1:])
	return origin{Writer: rest[:i], Seq: seq}, err == nil
}

// appendAsWriter commits body at this writer's next seq, keyed by the store clock, and again at a
// later time if it landed more than listSlack after, as a reader may have listed past the first.
func (c *storeCatalog) appendAsWriter(ctx context.Context, body []byte) error {
	if c.seq < 0 {
		if err := c.recoverSeq(ctx); err != nil {
			return err
		}
	}
	for {
		at := c.storeNow()
		err := c.putCommit(ctx, c.writerKey(at, c.writer, c.seq), body)
		switch {
		case errors.Is(err, storage.ErrExists):
			c.seq++
		case err != nil:
			return err
		case c.storeNow().Sub(at) <= listSlack:
			c.seq++
			return nil
		}
	}
}

// recoverSeq finds this writer's next seq past the snapshot's count and its newest key, listing its
// own keys a bucket at a time back to the later of its last run's start, which each run marks, and
// the snapshot's bucket, and one past the newest it finds, as the clock may step back. It commits
// that newest again in the current bucket, in case the last run died before doing so.
func (c *storeCatalog) recoverSeq(ctx context.Context) error {
	snap, err := c.loadSnapshot(ctx)
	if err != nil {
		return err
	}
	now, runs := c.storeNow(), strings.TrimSuffix(c.writers, "w/")+"runs/"+c.writer+"/"
	var started, keys []string
	if err := storage.Retry(ctx, func() (err error) { started, err = c.store.List(ctx, runs, ""); return err }); err != nil {
		return err
	}
	mark := func() error { return c.store.PutIfAbsent(ctx, runs+bucketOf(now.Add(-bucketWidth)), nil) }
	if err := storage.Retry(ctx, mark); !errors.Is(cmp.Or(err, storage.ErrExists), storage.ErrExists) {
		return fmt.Errorf("catalog: mark writer run: %w", err)
	}
	seq, oldest, newest := snap.Counts[c.writer], bucketOf(now.Add(-bucketWidth)), ""
	if len(started) > 0 {
		oldest = max(path.Base(started[len(started)-1]), snap.Bucket)
	}
	for at := now; bucketOf(at) >= oldest; at = at.Add(-bucketWidth) {
		if err := storage.Retry(ctx, func() (err error) {
			keys, err = c.store.List(ctx, c.writers+bucketOf(at)+"/", "")
			return err
		}); err != nil {
			return err
		}
		if key, o := c.newestOf(keys); key != "" && o.Seq >= seq {
			seq, newest, oldest = o.Seq+1, key, max(oldest, bucketOf(at.Add(-bucketWidth)))
		}
	}
	c.seq = seq
	if newest == "" || c.landedSince(newest, now.Add(-listSlack)) {
		return nil
	}
	body, err := c.store.GetSuffix(ctx, newest, math.MaxInt64)
	if err == nil {
		c.seq--
		err = c.appendAsWriter(ctx, body)
	}
	if err != nil {
		c.seq = -1
	}
	return err
}

// newestOf is this writer's commit of the highest seq among keys, and its origin.
func (c *storeCatalog) newestOf(keys []string) (newest string, at origin) {
	at.Seq = -1
	for _, key := range keys {
		if o, _ := c.originOf(key); o.Writer == c.writer && o.Seq > at.Seq {
			newest, at = key, o
		}
	}
	return newest, at
}

// landedSince reports whether the commit at key was put at or after t; one keyed before this layout
// has no time and is never.
func (c *storeCatalog) landedSince(key string, t time.Time) bool {
	ms, _, _ := strings.Cut(path.Base(key), "-")
	n, err := strconv.ParseInt(ms, 10, 64)
	return err == nil && !time.UnixMilli(n).Before(t)
}

// readWriters reads the writer commits put since its last listing less listSlack, each writer's
// through its first one missing.
func (c *storeCatalog) readWriters(ctx context.Context) error {
	now := c.storeNow()
	keys, err := c.store.List(ctx, c.writers, cmp.Or(c.cursor, c.writers+c.bucket))
	if err != nil {
		return fmt.Errorf("catalog: list writer commits: %w", err)
	}
	// A writer's keys list in the order the store clock put them, which steps back when its
	// offset is read again from a server's whole-second date, so they are read in seq order:
	// read by key, a commit keyed before the one ahead of it would be skipped, and its
	// writer's every later one with it.
	commits := make([]listedCommit, len(keys))
	for i, key := range keys {
		o, ok := c.originOf(key)
		commits[i] = listedCommit{key, o, ok}
	}
	slices.SortStableFunc(commits, func(a, b listedCommit) int { return cmp.Compare(a.Seq, b.Seq) })
	counts := maps.Clone(c.counts)
	var toRead []listedCommit
	for _, l := range commits {
		if !l.ok || l.Seq != counts[l.Writer] {
			continue
		}
		toRead = append(toRead, l)
		counts[l.Writer]++
	}
	cutoff := c.cutoff()
	cold := c.loadedAt.IsZero() && c.retention > 0
	var dropped int
	for batch := range slices.Chunk(toRead, commitBatch) {
		batchKeys := make([]string, len(batch))
		for i, l := range batch {
			batchKeys[i] = l.key
		}
		groups, err := c.readCommitGroups(ctx, batchKeys)
		if err != nil {
			return err
		}
		dropped += c.applyCommitBatch(batch, groups, cutoff, cold)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.finishWriterLoad(ctx, cold, len(toRead), dropped)
	from := now.Add(-listSlack)
	c.bucket, c.cursor = bucketOf(from), fmt.Sprintf("%s%s/%013d", c.writers, bucketOf(from), from.UnixMilli())
	return nil
}

func (c *storeCatalog) finishWriterLoad(ctx context.Context, cold bool, commits, dropped int) {
	if dropped > 0 {
		for w, n := range c.counts {
			c.floors[w] = max(c.floors[w], n)
		}
	}
	if cold && commits > 0 {
		slog.Default().InfoContext(ctx, "catalog cold load", "commits", commits, "live_entries", len(c.entries), "dropped_superseded", dropped)
	}
}

type listedCommit struct {
	key string
	origin
	ok bool
}

func (c *storeCatalog) applyCommitBatch(batch []listedCommit, groups [][]segment.Descriptor, cutoff time.Time, cold bool) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var dropped int
	var hadSupersedes bool
	for i, ds := range groups {
		o := batch[i].origin
		for _, d := range ds {
			if cold && len(c.supersededBy[d.ID]) > 0 {
				delete(c.supersededBy, d.ID)
				dropped++
				continue
			}
			c.add(entry{origin: o, D: d}, cutoff)
			if len(d.Supersedes) > 0 {
				hadSupersedes = true
			}
		}
		c.counts[o.Writer] = o.Seq + 1
	}
	if cold && hadSupersedes {
		dropped += c.pruneSupersededLocked()
	}
	return dropped
}

// pruneSupersededLocked removes entries already superseded during a cold load so dead raw
// descriptors do not accumulate in RAM until collect runs. Callers hold c.mu.
func (c *storeCatalog) pruneSupersededLocked() int {
	kept := c.entries[:0]
	var dropped int
	for _, e := range c.entries {
		if len(c.supersededBy[e.D.ID]) > 0 {
			delete(c.supersededBy, e.D.ID)
			dropped++
			continue
		}
		kept = append(kept, e)
	}
	clear(c.entries[len(kept):])
	c.entries = kept
	return dropped
}
