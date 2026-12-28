# DataFocal

Open-source observability built directly on object storage—combining logs, distributed tracing, guided drill-down, and AI coding agent observability in one lightweight Go engine.

[DataFocal Cloud (Free Starter)](https://datafocal.ai) · [Docs](https://datafocal.ai/docs/) · [How it works](docs/architecture.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## Why DataFocal

- **Real drill-down instead of raw text grep.** Start from an overview, anomaly, or error spike and drill straight down into the affected service, clustered log pattern, Kubernetes pod restart/OOM, or exact raw lines—with built-in spike explanation, correlation, and root-cause walks.
- **Unified distributed tracing and logs.** Traces, spans, service graphs, and trace shapes live in the same object-storage segments as your logs and correlate by trace/span ID—no separate Jaeger or Tempo backend to run.
- **Cost efficiency by architecture.** Collectors parse and index at the edge and write immutable, self-indexed segments straight to S3, R2, GCS, Azure Blob, or MinIO. Queries prune using segment footers instead of scanning raw blocks. With no Elasticsearch, ClickHouse, or Loki cluster and no central ingest tier, you don't pay per-GB ingest fees or have to drop logs to control your bill.
- **Native observability across AI coding agents.** Passively normalizes local transcripts from Claude Code, Codex, Copilot CLI, Antigravity, and Gemini CLI (plus LLM gateways and OTel GenAI traces) with no proxy or SDK. See what is filling the context window, when memory or compaction events bust prompt caching, which sessions spiral into retry loops, and how agents and models benchmark on your own repos.
- **Built for both humans and MCP agents.** The same typed diagnostic tools power the web UI and `/mcp`, so your coding agent can drill into production traces and logs—or its own session history—without copy-pasting stack traces.

## DataFocal Cloud

If you don't want to run MinIO, Kubernetes, or a querier yourself, [DataFocal Cloud](https://datafocal.ai) hosts the querier, compactor, auth, and MCP endpoint for you. Pricing is per collector plus storage at cost—no per-GB ingest fees—with a free starter tier (no credit card), one-line installers for macOS, Linux, Windows, and Kubernetes (including an AI-only laptop mode), and hosted HTTP/OTLP ingest.

## Run on kind

With `docker`, `kind`, `kubectl`, and `helm` installed, `make deploy-kind` creates (or reuses) the `datafocal` kind cluster, builds and loads the images, and installs the Helm chart in [deploy/helm/datafocal](deploy/helm/datafocal) into the `datafocal` namespace. That starts MinIO, a collector DaemonSet shipping container logs, the querier, and the compactor (which merges complete stream-hours into one segment every minute and folds the catalog into snapshots). `make undeploy-kind` removes it.

DataFocal never deletes objects from the bucket; set bucket lifecycle rules instead:

- `<tenant>/raw/` and `<tenant>/window/` — expire after a few days (any hour the compactor has not merged by then is lost)
- `<tenant>/hour/` — expire after your retention period (match the querier's and compactor's `retention` setting)
- `<tenant>/catalog/snapshot/` — expire after a day
- `<tenant>/catalog/v1/` — never expire

Port-forward the querier:

```sh
kubectl --context kind-datafocal -n datafocal port-forward svc/datafocal-querier 8080:8080
```

The UI is at `http://localhost:8080/ui/` and the MCP endpoint is at `http://localhost:8080/mcp`:

```sh
claude mcp add --transport http DataFocal http://localhost:8080/mcp
agy mcp add datafocal http://localhost:8080/mcp
```

Any querier replica can serve any call, and results are capped at `mcp_result_tokens` (20,000 by default) so they fit inside an agent's context budget.

## Run locally (Linux)

On Linux with systemd and Docker, `make install-local` builds `collector`, `querier`, and `compactor` into `~/.local/bin` and runs them as systemd user services backed by a local MinIO container on `localhost:9000`. The collector follows the system journal and local coding agent transcripts under `~/.claude`, `~/.codex`, `~/.copilot`, `~/.gemini/antigravity`, and `~/.gemini/antigravity-cli`, while a cAdvisor container samples host and container stats for the Resources view. Setting `CLAUDE_QUOTA=1` also configures Claude Code's status line (if unset) to log account quota for the AI view's Quota tab.

To collect your local machine's logs alongside a kind cluster instead, run `make install-local-kind`. It deploys the checkout to kind like `make deploy-kind`, then runs only the collector locally pointing at the cluster's MinIO so one compactor and querier serve both.

`make uninstall-local` removes the services and containers while keeping the `datafocal-minio` volume and offsets in `~/.local/state/datafocal`. User services stop on logout unless `loginctl enable-linger` is set, and reading the system journal requires membership in `systemd-journal`, `wheel`, or `adm`.

## Develop

- `make check` — pre-merge gate (format, vet, lint, semgrep, race tests)
- `make test` — Go test suite
- `make web-check` — frontend checks
- `make seed` / `make serve` — generate a demo corpus in `./.localdata` and run the querier over it

See [CONTRIBUTING.md](CONTRIBUTING.md) and [docs/STYLE.md](docs/STYLE.md).

## License

[Apache License 2.0](LICENSE). Test fixtures under `internal/e2e/testdata/ai` carry their own upstream licenses; see the README there.
