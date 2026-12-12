// Package producers holds what the collector knows of each log producer, one JSON file per
// producer, so supporting a new one is a file here and no Go.
package producers

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"sync"
	"sync/atomic"
)

//go:embed *.json
var embedded embed.FS

var (
	dirs  = []fs.FS{embedded}
	added atomic.Int64 // Add's calls, so Cached sees each directory added
)

// Add adds dir's producer files after the embedded ones, as the collector adds an
// operator's before any package reads a section.
func Add(dir fs.FS) {
	dirs = append(dirs, dir)
	added.Add(1)
}

// Cached is load's result, loaded again after Add adds a directory or load fails, for a
// package that reads its section on every line.
func Cached[T any](load func() (T, error)) func() (T, error) {
	type loaded struct {
		added int64
		v     T
	}
	var (
		last atomic.Pointer[loaded]
		mu   sync.Mutex // one load at a time, as load may rewrite what an earlier one returned
	)
	return func() (T, error) {
		n := added.Load()
		if l := last.Load(); l != nil && l.added == n {
			return l.v, nil
		}
		mu.Lock()
		defer mu.Unlock()
		if l := last.Load(); l != nil && l.added == n {
			return l.v, nil
		}
		v, err := load()
		if err == nil {
			last.Store(&loaded{n, v})
		}
		return v, err
	}
}

// Section is the named section of every producer file, in file name order; each package
// decodes its own.
func Section[T any](name string) ([]T, error) {
	var all []T
	for _, dir := range dirs {
		items, err := section[T](dir, name)
		if err != nil {
			return nil, err
		}
		all = append(all, items...)
	}
	return all, nil
}

func section[T any](dir fs.FS, name string) ([]T, error) {
	var all []T
	paths, _ := fs.Glob(dir, "*.json") // the pattern is valid
	for _, path := range paths {
		var sections map[string]json.RawMessage
		data, err := fs.ReadFile(dir, path)
		if err == nil {
			err = json.Unmarshal(data, &sections)
		}
		if err != nil {
			return nil, fmt.Errorf("producers: %s: %w", path, err)
		}
		raw, ok := sections[name]
		if !ok {
			continue
		}
		var items []T
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields() // a misspelt key would otherwise be ignored
		if err := dec.Decode(&items); err != nil {
			return nil, fmt.Errorf("producers: %s: %s: %w", path, name, err)
		}
		all = append(all, items...)
	}
	return all, nil
}
