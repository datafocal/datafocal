import type { ListAlertsResponse, TestAlertTargetResponse } from "@datafocal/api";
import { navigate, useParams, type ViewProps } from "@datafocal/shell";
import { ImportForm, Panel, Show, useAnswer } from "@datafocal/ui";
import { createElement, type ReactElement, type ReactNode, useState } from "react";
import { button } from "./doc";
import "./slos.css";

type AlertRow = ListAlertsResponse["alerts"][number];
type TargetRow = ListAlertsResponse["targets"][number];
type TestRes = TestAlertTargetResponse["result"];

const alertStates = ["", "firing", "pending", "no_data", "ok"];
const alertSources = ["", "slo", "rule"];

const fmtTime = (t: string | undefined) => (t ? t.slice(0, 19).replace("T", " ") : "—");

const toneOf = (status: string): string => {
  if (status === "firing" || status === "failing" || status === "misconfigured") {
    return "err";
  }
  if (status === "pending" || status === "no_data") {
    return "warn";
  }
  return "ok";
};

const statusPill = (status: string, extra?: string): ReactNode =>
  createElement(
    "span",
    { className: `slo-state slo-${toneOf(status)}` },
    createElement("i"),
    extra ? `${status} · ${extra}` : status,
  );

function testNote(res: TestRes | string | undefined): ReactNode {
  if (res === undefined) {
    return null;
  }
  if (typeof res === "string") {
    return createElement("div", { className: "slo-delivery-err" }, res);
  }
  if (res.ok) {
    return createElement(
      "div",
      { className: "slo-sub" },
      `OK (${res.status_code ?? 200} · ${res.duration_ms}ms)`,
    );
  }
  return createElement("div", { className: "slo-delivery-err" }, res.error ?? "Failed");
}

function TargetRowView(p: {
  t: TargetRow;
  testing: boolean;
  result: TestRes | string | undefined;
  onTest: () => void;
}): ReactElement {
  const { t } = p;
  return createElement(
    "tr",
    null,
    createElement(
      "td",
      null,
      createElement("strong", null, t.display_name || t.name),
      t.secret_ref && createElement("div", { className: "slo-sub" }, `secret: ${t.secret_ref}`),
    ),
    createElement("td", null, t.kind),
    createElement(
      "td",
      null,
      statusPill(t.status, t.consecutive_failures ? `${t.consecutive_failures} failed` : undefined),
    ),
    createElement("td", null, fmtTime(t.last_attempt_at)),
    createElement(
      "td",
      { className: t.last_error ? "slo-delivery-err" : "slo-sub" },
      t.last_error || "—",
    ),
    createElement(
      "td",
      null,
      button(p.testing ? "Testing…" : "Test", p.onTest),
      testNote(p.result),
    ),
  );
}

function TargetTable({
  client,
  targets,
}: {
  client: ViewProps["client"];
  targets: readonly TargetRow[];
}): ReactElement {
  const [testing, setTesting] = useState<string | null>(null);
  const [results, setResults] = useState<Readonly<Record<string, TestRes | string>>>({});

  const runTest = (name: string) => {
    setTesting(name);
    void client
      .call("test_alert_target", { target: name })
      .then((env) => setResults((prev) => ({ ...prev, [name]: env.data.result })))
      .catch((err: unknown) =>
        setResults((prev) => ({
          ...prev,
          [name]: err instanceof Error ? err.message : String(err),
        })),
      )
      .finally(() => setTesting((cur) => (cur === name ? null : cur)));
  };

  if (targets.length === 0) {
    return createElement(
      "p",
      { className: "slo-sub" },
      "No AlertNotificationTarget definitions configured yet. Import one to route alerts to Alertmanager, Slack, PagerDuty, or a webhook.",
    );
  }
  return createElement(
    "table",
    { className: "slo-table", "aria-label": "Notification targets" },
    createElement(
      "thead",
      null,
      createElement(
        "tr",
        null,
        ["Target", "Kind", "Status", "Last attempt", "Error", "Test"].map((h) =>
          createElement("th", { key: h }, h),
        ),
      ),
    ),
    createElement(
      "tbody",
      null,
      targets.map((t) =>
        createElement(TargetRowView, {
          key: t.name,
          t,
          testing: testing === t.name,
          result: results[t.name],
          onTest: () => runTest(t.name),
        }),
      ),
    ),
  );
}

function alertNameCell(a: AlertRow): ReactNode {
  const label = [a.name, a.condition, a.group].filter(Boolean).join(" · ");
  const onOpen =
    a.source === "slo"
      ? () => navigate({ view: "slos", slo: a.name, ...(a.group && { group: a.group }) })
      : a.query
        ? () => navigate({ view: "logs", query: a.query ?? "", title: a.name })
        : undefined;
  return [
    onOpen
      ? createElement("button", { type: "button", className: "slo-link", onClick: onOpen }, label)
      : label,
    a.summary && createElement("div", { className: "slo-sub" }, a.summary),
  ];
}

function deliveriesCell(a: AlertRow): ReactNode {
  const ds = a.deliveries ?? [];
  if (ds.length === 0) {
    return (a.targets ?? []).join(", ") || "—";
  }
  return ds.map((d) =>
    createElement(
      "div",
      {
        key: d.target,
        className:
          d.status === "failing" || d.status === "misconfigured" ? "slo-delivery-err" : "slo-sub",
        title: d.last_error,
      },
      `${d.target}: ${d.status}${d.last_error ? ` (${d.last_error})` : ""}`,
    ),
  );
}

function AlertTable({ alerts }: { alerts: readonly AlertRow[] }): ReactElement {
  if (alerts.length === 0) {
    return createElement("p", { role: "status", className: "slo-sub" }, "No alerts match.");
  }
  return createElement(
    "table",
    { className: "slo-table", "aria-label": "Alerts" },
    createElement(
      "thead",
      null,
      createElement(
        "tr",
        null,
        ["State", "Alert", "Source", "Severity", "Value", "Deliveries"].map((h) =>
          createElement("th", { key: h }, h),
        ),
      ),
    ),
    createElement(
      "tbody",
      null,
      alerts.map((a) =>
        createElement(
          "tr",
          { key: a.fingerprint },
          createElement(
            "td",
            null,
            statusPill(a.state),
            a.since && createElement("div", { className: "slo-sub" }, fmtTime(a.since)),
          ),
          createElement("td", null, alertNameCell(a)),
          createElement("td", null, a.source),
          createElement("td", null, a.severity ?? "—"),
          createElement(
            "td",
            null,
            a.value == null ? "—" : `${a.value.toFixed(2)} ${a.op ?? ">="} ${a.threshold}`,
          ),
          createElement("td", null, deliveriesCell(a)),
        ),
      ),
    ),
  );
}

interface FilterState {
  readonly state: string;
  readonly source: string;
  readonly failing: string;
}

function navigateAlerts(cur: FilterState, patch: Partial<FilterState>): void {
  const next = { ...cur, ...patch };
  navigate({
    view: "alerts",
    ...(next.state ? { state: next.state } : {}),
    ...(next.source ? { source: next.source } : {}),
    ...(next.failing ? { failing: next.failing } : {}),
  });
}

function AlertsHeader(p: {
  query: string;
  setQuery: (q: string) => void;
  filters: FilterState;
}): ReactElement {
  return createElement(
    "header",
    null,
    createElement("h2", null, "Alerts"),
    createElement("input", {
      type: "search",
      "aria-label": "Search alerts",
      placeholder: "Search by name, service, group",
      value: p.query,
      onChange: (e: { target: { value: string } }) => p.setQuery(e.target.value),
    }),
    createElement(
      "select",
      {
        "aria-label": "Alert state",
        value: p.filters.state,
        onChange: (e: { target: { value: string } }) =>
          navigateAlerts(p.filters, { state: e.target.value }),
      },
      alertStates.map((s) => createElement("option", { key: s, value: s }, s || "every state")),
    ),
    createElement(
      "select",
      {
        "aria-label": "Alert source",
        value: p.filters.source,
        onChange: (e: { target: { value: string } }) =>
          navigateAlerts(p.filters, { source: e.target.value }),
      },
      alertSources.map((s) => createElement("option", { key: s, value: s }, s || "every source")),
    ),
    createElement(
      "label",
      { className: "alert-filter" },
      createElement("input", {
        type: "checkbox",
        checked: p.filters.failing === "1",
        onChange: (e: { target: { checked: boolean } }) =>
          navigateAlerts(p.filters, { failing: e.target.checked ? "1" : "" }),
      }),
      "Failing deliveries",
    ),
    createElement(
      "div",
      { className: "slo-actions" },
      button("Import", () => navigate({ view: "alerts", mode: "import" })),
    ),
  );
}

// AlertsView lists active SLO and standalone AlertRule states, target health, and delivery failures.
export function AlertsView({ client }: ViewProps): ReactElement {
  const params = useParams();
  const [query, setQuery] = useState("");
  const filters: FilterState = {
    state: params["state"] ?? "",
    source: params["source"] ?? "",
    failing: params["failing"] === "1" ? "1" : "",
  };

  if (params["mode"] === "import") {
    return createElement(ImportForm, { client, onSaved: () => navigate({ view: "alerts" }) });
  }

  const req = {
    ...(filters.state && { state: filters.state }),
    ...(filters.source && { source: filters.source }),
    ...(filters.failing && { failing_only: true }),
    ...(query && { query }),
  };
  const answer = useAnswer(
    JSON.stringify(req),
    async () => (await client.call("list_alerts", req)).data,
  );

  return createElement(
    "div",
    { className: "slos" },
    createElement(AlertsHeader, { query, setQuery, filters }),
    createElement(Show<ListAlertsResponse>, {
      answer,
      render: (data) => [
        data.delivery_errors > 0 &&
          createElement(
            "div",
            { key: "banner", role: "alert", className: "slo-delivery-banner" },
            `${data.delivery_errors} notification ${data.delivery_errors === 1 ? "target is" : "targets are"} failing delivery or missing secrets. Check the target status below.`,
          ),
        createElement(
          Panel,
          { key: "targets", title: "Notification targets" },
          createElement(TargetTable, { client, targets: data.targets }),
        ),
        createElement(
          Panel,
          { key: "alerts", title: "Evaluated alerts" },
          createElement(AlertTable, { alerts: data.alerts }),
        ),
      ],
    }),
  );
}
