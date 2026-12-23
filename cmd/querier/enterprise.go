package main

import (
	"net/http"

	"github.com/datafocal/datafocal/internal/querier"
)

// Enterprise is what an enterprise build adds to the querier: settings, read from the file and
// the environment with the rest, and the tools, handlers and sign-in they turn on. This build
// adds none; an enterprise build replaces this file and leaves the rest of the command alone.
type Enterprise struct{}

// enterpriseOptions adds the build's tools and handlers to opts.
func (Enterprise) enterpriseOptions(*querier.Options) {}

// enterpriseSignIn puts the build's sign-in in front of h.
func (Enterprise) enterpriseSignIn(h http.Handler) (http.Handler, error) { return h, nil }
