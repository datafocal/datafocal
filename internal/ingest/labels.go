package ingest

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/datafocal/datafocal/internal/segment"
	"github.com/datafocal/datafocal/internal/value"
)

// A source's path can name what its files are about: each {name} in it matches part of one
// path segment, as * does, and becomes the name column of every record read from a file it
// matched. Its Labels add columns of fixed text, in which {name} is what the path's {name}
// matched; a placeholder whose name starts with _ is only for labels, and is no column. So
// one source for every app's logs, under folders named for the region, cluster and app,
//
//	{"path": "logs/{region}-{_cluster}-{app}-{_instance}/*.log",
//	 "labels": {"cluster": "{region}-{_cluster}", "service": "{app}"}}
//
// labels each app's lines with its region, cluster and service without a source per app. A record's own
// columns win: a label fills in only what the device didn't write.

// placeholder is a {name} in a source's path or a label's text; leading is one starting it.
var (
	placeholder = regexp.MustCompile(`\{([a-z_][a-z0-9_]*)\}`)
	leading     = regexp.MustCompile(`^\{([a-z_][a-z0-9_]*)\}`)
)

// labeler adds a source's columns to the records of one of its files.
type labeler struct {
	path   *regexp.Regexp // the source's path, its placeholders captured
	labels map[string]string
}

// globPattern is the source's path with its placeholders as *, for globbing.
func (s Source) globPattern() string { return placeholder.ReplaceAllString(s.Path, "*") }

// labeler is s's, nil when its path names nothing and it has no labels.
func (s Source) labeler() (*labeler, error) {
	if len(s.Labels) == 0 && !placeholder.MatchString(s.Path) {
		return nil, nil
	}
	re, err := pathPattern(s.Path)
	if err != nil {
		return nil, err
	}
	for name, text := range s.Labels {
		if !placeholder.MatchString("{" + name + "}") {
			return nil, fmt.Errorf("label %q: not a column name", name)
		}
		for _, m := range placeholder.FindAllStringSubmatch(text, -1) {
			if re.SubexpIndex(m[1]) < 0 {
				return nil, fmt.Errorf("label %s: the path has no {%s}", name, m[1])
			}
		}
	}
	return &labeler{path: re, labels: s.Labels}, nil
}

// columns are what s adds to the records of its file at path; none when it adds nothing.
func (s Source) columns(path string) []segment.Column {
	l, err := s.labeler() // New checked it
	if l == nil || err != nil {
		return nil
	}
	return l.columns(path)
}

// pathPattern is a regular expression matching the paths pattern does, as glob reads it,
// capturing each placeholder: * and ? stay within a segment, /**/ spans any depth of
// directories, and a {name} matches as little of one segment as the rest allows.
func pathPattern(pattern string) (*regexp.Regexp, error) {
	p := filepath.ToSlash(pattern)
	var b strings.Builder
	b.WriteString("^")
	seen := map[string]bool{}
	for p != "" {
		switch {
		case strings.HasPrefix(p, "/**/"):
			b.WriteString("/(?:[^/]+/)*")
			p = p[len("/**/"):]
		case leading.MatchString(p):
			m := leading.FindStringSubmatch(p)
			if seen[m[1]] {
				return nil, fmt.Errorf("path %s: {%s} twice", pattern, m[1])
			}
			seen[m[1]] = true
			fmt.Fprintf(&b, "(?P<%s>[^/]+?)", m[1])
			p = p[len(m[0]):]
		case p[0] == '*':
			b.WriteString("[^/]*")
			p = p[1:]
		case p[0] == '?':
			b.WriteString("[^/]")
			p = p[1:]
		case p[0] == '[':
			end := strings.IndexByte(p, ']')
			if end < 0 {
				return nil, fmt.Errorf("path %s: unclosed [", pattern)
			}
			b.WriteString(p[:end+1])
			p = p[end+1:]
		default:
			b.WriteString(regexp.QuoteMeta(p[:1]))
			p = p[1:]
		}
	}
	b.WriteString("$")
	return regexp.Compile(b.String())
}

// columns are what l adds to the records of the file at path: what each placeholder matched,
// and each label's text with them filled in.
func (l *labeler) columns(path string) []segment.Column {
	m := l.path.FindStringSubmatch(filepath.ToSlash(path))
	if m == nil {
		return nil
	}
	matched := map[string]string{}
	var cols []segment.Column
	for i, name := range l.path.SubexpNames() {
		if name != "" {
			matched[name] = m[i]
			if !strings.HasPrefix(name, "_") {
				cols = append(cols, text(name, m[i]))
			}
		}
	}
	for name, t := range l.labels {
		cols = append(cols, text(name, placeholder.ReplaceAllStringFunc(t, func(p string) string {
			return matched[p[1:len(p)-1]]
		})))
	}
	return cols
}

func text(name, v string) segment.Column {
	return segment.Column{Name: name, Type: value.TypeString, Value: value.Value{String: v}}
}

// label adds the columns of path's source to record, but none it already has.
func (i *ingest) label(path string, record segment.Record) segment.Record {
	for _, c := range i.labeled[path] {
		if !hasColumn(record, c.Name) {
			record.Columns = append(record.Columns, c)
		}
	}
	return record
}

func hasColumn(r segment.Record, name string) bool {
	for _, c := range r.Columns {
		if c.Name == name {
			return true
		}
	}
	return false
}
