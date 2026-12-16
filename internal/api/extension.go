package api

import (
	"context"

	"github.com/datafocal/datafocal/internal/query"
)

// Tool is a tool for an extension to register beside the built-in ones: its JSON Schema
// is inferred from Req, its request decoded as the built-in tools' are, and its answers
// cached by snapshot. The HTTP route, describe entry and MCP tool follow from registering it.
func Tool[Req, Resp any](name, doc string, run func(context.Context, Req) (query.Envelope[Resp], error)) ToolDef {
	return ToolDef{Name: name, Doc: doc, Schema: inferSchema[Req](), Handler: bind(run), Caching: CacheBySnapshot}
}
