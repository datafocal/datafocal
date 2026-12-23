package querier

import (
	"context"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/datafocal/datafocal/internal/api"
	"github.com/datafocal/datafocal/internal/catalog"
	"github.com/datafocal/datafocal/internal/query"
	"github.com/datafocal/datafocal/internal/query/tools"
	"github.com/datafocal/datafocal/internal/segment"
	"github.com/datafocal/datafocal/internal/selector"
	"github.com/datafocal/datafocal/internal/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestQueryPastRetentionReadsNoSegment pins that a search over a window wholly past
// retention answers empty without a GET, though a lifecycle rule deleted its segments.
func TestQueryPastRetentionReadsNoSegment(t *testing.T) {
	ctx := t.Context()
	const retention = 7 * 24 * time.Hour
	hour := time.Now().Add(-30 * 24 * time.Hour).Truncate(time.Hour)
	cat := catalog.NewWithRetention(storage.NewFS(t.TempDir()), "acme", retention)
	require.NoError(t, cat.Append(ctx, segment.Descriptor{
		ID:        "expired",
		TimeRange: segment.TimeRange{Min: hour, Max: hour.Add(time.Hour)},
		Object:    segment.ObjectLocation{Provider: "fs", Key: "acme/hour/expired.seg"},
	}))
	gets := 0
	deleted := func() error { gets++; return fs.ErrNotExist }
	store := storage.Fake{
		GetRangeFn:  func(string, int64, int64) ([]byte, error) { return nil, deleted() },
		GetSuffixFn: func(string, int64) ([]byte, error) { return nil, deleted() },
	}

	env, err := Open(Options{Catalog: cat, Store: store}).Tools().SearchLogs(ctx, tools.SearchRequest{
		Selector: selector.Selector{Time: selector.TimeSpec{From: hour.Format(time.RFC3339), To: hour.Add(time.Hour).Format(time.RFC3339)}},
	})
	require.NoError(t, err)
	assert.Empty(t, env.Data.Lines)
	assert.Zero(t, gets, "GETs of segments past retention")
}

// An extension's tool is served at its route beside the built-in ones and a mount's handler at
// its pattern, each answering from the built-in tools it was given; the rest of the API is unchanged.
func TestOpenServesExtensionsAndMounts(t *testing.T) {
	type echoReq struct {
		Say string `json:"say"`
	}
	var given, mounted tools.Tools
	extend := func(t tools.Tools) []api.ToolDef {
		given = t
		return []api.ToolDef{api.Tool("echo", "Echo what it is told.",
			func(_ context.Context, r echoReq) (query.Envelope[echoReq], error) {
				return query.Envelope[echoReq]{Data: r}, nil
			})}
	}
	mount := func(t tools.Tools) []Mount {
		mounted = t
		files := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "file "+r.URL.Path) })
		return []Mount{{Pattern: "GET /v1/files/", Handler: files}}
	}
	app := Open(Options{
		Catalog:    catalog.NewWithRetention(storage.NewFS(t.TempDir()), "acme", time.Hour),
		Store:      storage.NewFS(t.TempDir()),
		Extensions: []func(tools.Tools) []api.ToolDef{extend},
		Mounts:     []func(tools.Tools) []Mount{mount},
	})
	srv := httptest.NewServer(app.Handler())
	defer srv.Close()
	assert.Equal(t, app.Tools(), given)
	assert.Equal(t, app.Tools(), mounted)

	for _, tc := range []struct {
		method, path, body string
		status             int
		contains           string
	}{
		{"POST", "/v1/echo", `{"say":"hi"}`, http.StatusOK, `"say":"hi"`},
		{"GET", "/v1/files/a/b.png", "", http.StatusOK, "file /v1/files/a/b.png"},
		{"GET", "/healthz", "", http.StatusOK, ""},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, srv.URL+tc.path, strings.NewReader(tc.body))
		require.NoError(t, err)
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		_ = res.Body.Close()
		assert.Equal(t, tc.status, res.StatusCode, tc.path)
		assert.Contains(t, string(body), tc.contains, tc.path)
	}
}
