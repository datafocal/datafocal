package definitions

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/datafocal/datafocal/internal/storage"
)

// Directory is the definitions directory.
type Directory interface {
	// Load reads every .yaml, .yml and .json file under the directory, in path order.
	Load(ctx context.Context) ([]Document, []Error)
	// Save writes each document to the file it was loaded from, or <kind>/<name>.yaml,
	// refusing a read-only directory and a file holding other documents.
	Save(ctx context.Context, docs []Document) error
	// Writable reports whether Save can write definitions.
	Writable() bool
	// Watch calls onChange once a burst of changes settles, until ctx is done.
	Watch(ctx context.Context, onChange func()) error
}

type directory struct {
	dir      string
	limits   Limits
	writable bool
}

// Open returns the directory dir, which holds nothing when dir is empty.
func Open(dir string, limits Limits) Directory {
	d := directory{dir: dir, limits: limits}
	if f, err := os.CreateTemp(dir, ".writable-*"); dir != "" && err == nil {
		_ = f.Close()
		d.writable = os.Remove(f.Name()) == nil
	}
	return d
}

func (d directory) Writable() bool { return d.writable }

func (d directory) Load(_ context.Context) ([]Document, []Error) {
	if d.dir == "" {
		return nil, nil
	}
	docs, errs := readDir(d.dir)
	docs, bad := compile(docs, nil, d.limits)
	return docs, append(errs, bad...)
}

// readDir decodes every .yaml, .yml and .json file under dir, in path order, without compiling.
func readDir(dir string) ([]Document, []Error) {
	if dir == "" {
		return nil, nil
	}
	var docs []Document
	var errs []Error
	err := filepath.WalkDir(dir, func(p string, e fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		// A mounted ConfigMap's ..data and ..<timestamp> hold a second copy of every file,
		// which would reject both as duplicates, and a checkout's .git holds no definitions.
		case e.IsDir() && p != dir && strings.HasPrefix(e.Name(), "."):
			return fs.SkipDir
		case e.IsDir() || !isDefExt(p):
			return nil
		}
		content, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		more, bad := decode(content, rel)
		docs, errs = append(docs, more...), append(errs, bad...)
		return nil
	})
	if err != nil {
		errs = append(errs, Error{Path: dir, Message: err.Error()})
	}
	return docs, errs
}

func isDefExt(name string) bool {
	return slices.Contains([]string{".yaml", ".yml", ".json"}, filepath.Ext(name))
}

func (d directory) Save(ctx context.Context, docs []Document) error {
	existing, invalid := d.Load(ctx)
	paths, err := saveTargets(docs, existing, invalid, d.writable)
	if err != nil {
		return err
	}
	for i, doc := range docs {
		if err := d.write(paths[i], doc); err != nil {
			return err
		}
	}
	return nil
}

// saveTargets returns each document's relative path (its existing one or <kind>/<name>.yaml),
// refusing a read-only directory and any path holding more than one document.
func saveTargets(docs, existing []Document, invalid []Error, writable bool) ([]string, error) {
	held := map[string]int{}
	at := map[string]string{}
	for _, e := range existing {
		held[e.Path]++
		at[e.Kind+"/"+e.Name] = e.Path
	}
	for _, e := range invalid {
		held[e.Path]++
	}
	paths := make([]string, len(docs))
	for i, doc := range docs {
		paths[i] = path.Join(strings.ToLower(doc.Kind), doc.Name+".yaml")
		if p, ok := at[doc.Kind+"/"+doc.Name]; ok {
			paths[i] = p
		}
		switch {
		case !writable:
			return nil, fmt.Errorf("cannot save %s: the definitions directory is read-only, so export it and commit it instead", paths[i])
		case held[paths[i]] > 1:
			return nil, fmt.Errorf("cannot save %s %s: %s holds other documents too, so export it instead", doc.Kind, doc.Name, paths[i])
		}
	}
	return paths, nil
}

// write writes doc to path through a temporary file, so a reader never sees half of it.
func (d directory) write(rel string, doc Document) error {
	content, err := formatDoc(rel, doc)
	if err != nil {
		return err
	}
	full := filepath.Join(d.dir, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(full), ".save-*")
	if err != nil {
		return err
	}
	_, err = tmp.Write(content)
	if err = errors.Join(err, tmp.Close()); err == nil {
		err = os.Rename(tmp.Name(), full)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
		return fmt.Errorf("save %s: %w", full, err)
	}
	return nil
}

func formatDoc(rel string, doc Document) ([]byte, error) {
	format := FormatYAML
	if filepath.Ext(rel) == ".json" {
		format = FormatJSON
	}
	return Format([]Document{doc}, format)
}

// settle is how long the directory must be quiet before Watch reports a change.
const settle = 200 * time.Millisecond

func (d directory) Watch(ctx context.Context, onChange func()) error {
	if d.dir == "" {
		<-ctx.Done()
		return nil
	}
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	defer func() { _ = w.Close() }()
	watch := func(dir string) error {
		return filepath.WalkDir(dir, func(p string, e fs.DirEntry, err error) error {
			if err == nil && e.IsDir() {
				err = w.Add(p)
			}
			return err
		})
	}
	if err := watch(d.dir); err != nil {
		return err
	}
	return settled(ctx, w, watch, onChange)
}

// settled calls onChange once w's events have been quiet for settle, watching each
// directory created, until ctx is done.
func settled(ctx context.Context, w *fsnotify.Watcher, watch func(string) error, onChange func()) error {
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-w.Errors:
			return err
		case e := <-w.Events:
			if e.Has(fsnotify.Create) {
				_ = watch(e.Name)
			}
			timer.Reset(settle)
		case <-timer.C:
			onChange()
		}
	}
}

// defaultPoll is how often an object-store directory checks for definitions saved by another replica.
const defaultPoll = 10 * time.Second

type storeDirectory struct {
	store  storage.Store
	prefix string
	seed   directory
	limits Limits
	poll   time.Duration

	mu     sync.Mutex
	digest [32]byte
	seeded bool
}

// OpenStore returns a Directory backed by store under prefix (such as "<tenant>/definitions/"),
// layering over seedDir when non-empty so objects saved in store override seed files.
func OpenStore(store storage.Store, prefix, seedDir string, limits Limits) Directory {
	if store == nil || prefix == "" {
		return Open(seedDir, limits)
	}
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return &storeDirectory{
		store:  store,
		prefix: prefix,
		seed:   directory{dir: seedDir, limits: limits},
		limits: limits,
		poll:   defaultPoll,
	}
}

func (d *storeDirectory) Writable() bool { return true }

func (d *storeDirectory) Load(ctx context.Context) ([]Document, []Error) {
	seedDocs, errs := readDir(d.seed.dir)
	storeDocs, storeErrs, sum, err := d.readStore(ctx)
	if err != nil {
		errs = append(errs, Error{Path: d.prefix, Message: err.Error()})
	} else {
		d.mu.Lock()
		d.digest, d.seeded = sum, true
		d.mu.Unlock()
	}
	errs = append(errs, storeErrs...)
	docs, bad := compile(layer(seedDocs, storeDocs), nil, d.limits)
	return docs, append(errs, bad...)
}

func (d *storeDirectory) Save(ctx context.Context, docs []Document) error {
	existing, invalid, _, err := d.readStore(ctx)
	if err != nil {
		return fmt.Errorf("list definitions %s: %w", d.prefix, err)
	}
	paths, err := saveTargets(docs, existing, invalid, true)
	if err != nil {
		return err
	}
	for i, doc := range docs {
		content, err := formatDoc(paths[i], doc)
		if err != nil {
			return err
		}
		key := d.prefix + paths[i]
		if err := d.store.Put(ctx, key, content); err != nil {
			return fmt.Errorf("save %s: %w", key, err)
		}
	}
	slog.Default().InfoContext(ctx, "saved definitions", "store", "object", "prefix", d.prefix, "count", len(docs))
	return nil
}

func (d *storeDirectory) Watch(ctx context.Context, onChange func()) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errCh := make(chan error, 1)
	if d.seed.dir != "" {
		go func() {
			if err := d.seed.Watch(ctx, onChange); err != nil {
				errCh <- err
			}
		}()
	}
	ticker := time.NewTicker(d.poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-errCh:
			return err
		case <-ticker.C:
			d.pollOnce(ctx, onChange)
		}
	}
}

func (d *storeDirectory) pollOnce(ctx context.Context, onChange func()) {
	_, _, sum, err := d.readStore(ctx)
	if err != nil {
		slog.Default().WarnContext(ctx, "poll definitions", "prefix", d.prefix, "error", err)
		return
	}
	d.mu.Lock()
	changed := !d.seeded || sum != d.digest
	d.digest, d.seeded = sum, true
	d.mu.Unlock()
	if changed {
		slog.Default().InfoContext(ctx, "reloaded definitions", "prefix", d.prefix)
		onChange()
	}
}

// readStore decodes every definition object under d.prefix in key order, returning its
// documents, decode errors, a digest of the raw bytes, or the first storage error.
func (d *storeDirectory) readStore(ctx context.Context) ([]Document, []Error, [32]byte, error) {
	keys, err := d.store.List(ctx, d.prefix, "")
	if err != nil {
		return nil, nil, [32]byte{}, err
	}
	var docs []Document
	var errs []Error
	h := sha256.New()
	for _, key := range keys {
		rel := strings.TrimPrefix(key, d.prefix)
		if !isDefExt(rel) || hasHiddenSegment(rel) {
			continue
		}
		body, err := d.store.GetSuffix(ctx, key, math.MaxInt64)
		if err != nil {
			return nil, nil, [32]byte{}, err
		}
		_, _ = fmt.Fprintf(h, "%s\x00%d\x00", rel, len(body))
		_, _ = h.Write(body)
		more, bad := decode(body, rel)
		docs, errs = append(docs, more...), append(errs, bad...)
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return docs, errs, sum, nil
}

func hasHiddenSegment(rel string) bool {
	for seg := range strings.SplitSeq(rel, "/") {
		if strings.HasPrefix(seg, ".") {
			return true
		}
	}
	return false
}

// layer returns over's documents alongside every document in base whose Kind/Name over does not define.
func layer(base, over []Document) []Document {
	if len(base) == 0 {
		return over
	}
	if len(over) == 0 {
		return base
	}
	override := map[string]bool{}
	for _, doc := range over {
		override[doc.Kind+"/"+doc.Name] = true
	}
	merged := make([]Document, 0, len(base)+len(over))
	for _, doc := range base {
		if !override[doc.Kind+"/"+doc.Name] {
			merged = append(merged, doc)
		}
	}
	return append(merged, over...)
}
