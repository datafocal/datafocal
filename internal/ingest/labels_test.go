package ingest

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datafocal/datafocal/internal/collector"
	"github.com/datafocal/datafocal/internal/logformat"
	"github.com/datafocal/datafocal/internal/segment"
)

// One source for every device names each file's records from its folder: the path's
// placeholders become columns, but for those named _, labels build on them, and a column a
// record writes itself wins.
func TestLabelsNameRecordsFromTheirPath(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{
		"vendor/web-eu-01-app1/run-1.jsonl": `{"msg":"started"}` + "\n",
		"vendor/db-us-07-pg2/run-1.jsonl":   `{"msg":"started","region":"us-east"}` + "\n",
		"other/x.jsonl":                     `{"msg":"ignored"}` + "\n",
	} {
		path := filepath.Join(dir, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(body), 0o644))
	}
	got := map[string]map[string]string{}
	src := Source{
		Path:   filepath.Join(dir, "vendor", "{tier}-{region}-{_node}-{unit}", "run-*.jsonl"),
		Parse:  logformat.Config{Format: "json"},
		Labels: map[string]string{"site": "{region}-{_node}", segment.ColService: "{tier}-{region}-{_node}", "fleet": "blue"},
	}
	in, err := New(Config{StateDir: dir, FlushInterval: time.Hour, Sources: []Source{src}}, collector.Fake{
		CollectFn: func(r segment.Record) (collector.CollectResult, error) {
			cols := map[string]string{}
			for _, c := range r.Columns {
				cols[c.Name] = c.Value.String
			}
			got[cols["unit"]] = cols
			return collector.CollectResult{}, nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, in.Drain(context.Background()))
	require.Len(t, got, 2)
	for _, want := range []map[string]string{
		{"tier": "web", "region": "eu", "node": "", "unit": "app1", "site": "eu-01", segment.ColService: "web-eu-01", "fleet": "blue"},
		// The record's own region wins over the path's; labels still read the path's.
		{"tier": "db", "region": "us-east", "node": "", "unit": "pg2", "site": "us-07", segment.ColService: "db-us-07", "fleet": "blue"},
	} {
		for k, v := range want {
			assert.Equal(t, v, got[want["unit"]][k], "%s %s", want["unit"], k)
		}
	}
}

// pathPattern reads a path as glob does: * and ? stay within a segment, /**/ spans any depth.
func TestPathPatternMatchesAsGlobDoes(t *testing.T) {
	for _, c := range []struct {
		pattern, path string
		match         bool
		captured      map[string]string
	}{
		{"/logs/{host}/*.log", "/logs/a1/x.log", true, map[string]string{"host": "a1"}},
		{"/logs/{host}/*.log", "/logs/a1/b/x.log", false, nil},
		{"/logs/**/{app}-?.log", "/logs/a/b/web-1.log", true, map[string]string{"app": "web"}},
		{"/logs/**/{app}-?.log", "/logs/web-1.log", true, map[string]string{"app": "web"}},
		{"/logs/[ab]/{n}.log", "/logs/c/1.log", false, nil},
	} {
		re, err := pathPattern(c.pattern)
		require.NoError(t, err)
		m := re.FindStringSubmatch(c.path)
		require.Equal(t, c.match, m != nil, "%s %s", c.pattern, c.path)
		for name, v := range c.captured {
			assert.Equal(t, v, m[re.SubexpIndex(name)], "%s %s", c.pattern, name)
		}
	}
}

func TestNewRefusesLabelsNamingNoPlaceholder(t *testing.T) {
	dir := t.TempDir()
	for _, src := range []Source{
		{Path: filepath.Join(dir, "{a}", "*.log"), Labels: map[string]string{"b": "{c}"}},
		{Path: filepath.Join(dir, "{a}-{a}", "*.log")},
		{Path: filepath.Join(dir, "*.log"), Labels: map[string]string{"Bad Name": "x"}},
	} {
		_, err := New(Config{StateDir: dir, FlushInterval: time.Hour, Sources: []Source{src}}, collector.Fake{})
		assert.Error(t, err, src.Path)
	}
}
