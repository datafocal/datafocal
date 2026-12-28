package main

import (
	"errors"
	"flag"
	"fmt"
	"slices"
	"strings"

	"github.com/datafocal/datafocal/internal/collector"
	"github.com/datafocal/datafocal/internal/config"
	"github.com/datafocal/datafocal/internal/httpingest"
	"github.com/datafocal/datafocal/internal/ingest"
)

const (
	defaultConfigPath = "/etc/config/config.json"
	inputFiles        = "files"
	inputHTTP         = "http"
)

var validInputs = []string{inputFiles, inputHTTP}

// settings is the collector process's operator surface: the collector's batching
// settings, plus where segments are written and which inputs feed them.
type settings struct {
	collector.Config
	config.Store
	Ingest ingest.Config     `json:"ingest"`
	HTTP   httpingest.Config `json:"http"`
	// Inputs selects which ingest inputs run ("files", "http"); empty defaults to
	// files plus any configured listener.
	Inputs []string `json:"inputs" envconfig:"INPUTS"`
}

func (s settings) hasInput(name string) bool {
	if len(s.Inputs) == 0 {
		return name == inputFiles || (name == inputHTTP && s.HTTP.Listen != "")
	}
	return slices.Contains(s.Inputs, name)
}

func normalizeInputs(raw []string) ([]string, error) {
	var out []string
	for _, entry := range raw {
		for item := range strings.SplitSeq(entry, ",") {
			name := strings.ToLower(strings.TrimSpace(item))
			if name == "" {
				continue
			}
			if !slices.Contains(validInputs, name) {
				return nil, fmt.Errorf("unknown input %q, not one of %s", name, strings.Join(validInputs, ", "))
			}
			if !slices.Contains(out, name) {
				out = append(out, name)
			}
		}
	}
	return out, nil
}

// loadConfig layers the config file, the environment (DATAFOCAL_*) and args over the
// defaults, and validates the result.
func loadConfig(args []string) (settings, error) {
	cfg := settings{Config: collector.DefaultConfig()}
	flags := flag.NewFlagSet("collector", flag.ContinueOnError)
	flags.StringVar(&cfg.Tenant, "tenant", cfg.Tenant, "tenant the segments are written for")
	flags.StringVar(&cfg.Stream.Service, "service", cfg.Stream.Service, "stream service")
	flags.Func("labels", "comma-separated stream labels, as key=value,key=value", func(v string) error {
		labels, err := collector.ParseLabels(v)
		if err != nil {
			return err
		}
		collector.WithLabels(labels)(&cfg.Config)
		return nil
	})
	flags.DurationVar(&cfg.FlushInterval, "flush-interval", cfg.FlushInterval, "segment flush interval, such as 30s or 1m")
	flags.Int64Var(&cfg.FlushBytes, "flush-bytes", cfg.FlushBytes, "segment flush byte threshold")
	flags.IntVar(&cfg.MaxRows, "max-rows", cfg.MaxRows, "segment flush row threshold")
	flags.BoolVar(&cfg.Ingest.AIOnly, "ai-only", cfg.Ingest.AIOnly, "discover only AI agent session files, skipping host logs")
	flags.StringVar(&cfg.HTTP.Listen, "http-listen", cfg.HTTP.Listen, "address for HTTP/OTLP push ingest (empty disables)")
	flags.Func("inputs", "comma-separated ingest inputs to run, such as files,http (default: files plus configured listeners)", func(v string) error {
		cfg.Inputs = []string{v}
		return nil
	})
	cfg.Bind(flags)
	if err := config.Load(&cfg, defaultConfigPath, flags, args); err != nil {
		return settings{}, err
	}
	inputs, err := normalizeInputs(cfg.Inputs)
	if err != nil {
		return settings{}, err
	}
	cfg.Inputs = inputs
	if cfg.hasInput(inputHTTP) && cfg.HTTP.Listen == "" {
		return settings{}, errors.New("http input requires http-listen")
	}
	if err := cfg.Validate(); err != nil {
		return settings{}, err
	}
	return cfg, nil
}
