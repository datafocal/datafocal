package alert

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"unicode"
)

const secretEnvPrefix = "DATAFOCAL_ALERT_SECRET_"

var safeSecretRef = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// secretResolver resolves named notification secrets from in-memory overrides, mounted
// secret files, or DATAFOCAL_ALERT_SECRET_* environment variables, never from S3.
type secretResolver struct {
	dir    string
	inline map[string]string
}

// SecretEnvName returns the environment variable name that provides ref.
func SecretEnvName(ref string) string {
	var b strings.Builder
	b.WriteString(secretEnvPrefix)
	for _, r := range ref {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(unicode.ToUpper(r))
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// Resolve returns ref's secret value, or a descriptive error naming the env var without
// ever embedding secret material.
func (r secretResolver) Resolve(ref string) (string, error) {
	if ref == "" {
		return "", nil
	}
	if !safeSecretRef.MatchString(ref) {
		return "", fmt.Errorf("invalid secret reference %q", ref)
	}
	if v, ok := r.inline[ref]; ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v), nil
	}
	if r.dir != "" {
		if data, err := os.ReadFile(filepath.Join(r.dir, ref)); err == nil {
			if v := strings.TrimSpace(string(data)); v != "" {
				return v, nil
			}
		}
	}
	if v := strings.TrimSpace(os.Getenv(SecretEnvName(ref))); v != "" {
		return v, nil
	}
	return "", fmt.Errorf("missing secret %q (set %s or mount secret file)", ref, SecretEnvName(ref))
}
