import type { GetViewResponse, DataFocalClient, ListViewsResponse, TimeSpec } from "@datafocal/api";
import {
  navigate,
  resolve,
  useParams,
  useQueryRange,
  useTick,
  useTimeRange,
  type ViewProps,
} from "@datafocal/shell";
import { button, download, ImportForm, Show, useAnswer } from "@datafocal/ui";
import { createElement, type ReactElement, type ReactNode, useEffect, useState } from "react";
import { Builder } from "./builder";
import { Expanded } from "./expanded";
import { ViewPanel } from "./panel";
import "./views.css";

type View = GetViewResponse["view"];
type Variable = NonNullable<View["variables"]>[number];
type Change = { target: { value: string } };

// exportViews downloads the named views as one file.
const exportViews = (client: DataFocalClient, names: readonly string[]) =>
  void client
    .call("export_definitions", { names: names.map((n) => `View/${n}`) })
    .then((e) => download(`${names.length === 1 ? names[0] : "views"}.yaml`, e.data.content));

type Summary = ListViewsResponse["views"][number];
type Box = Summary["layout"][number];

// place puts a thumbnail's box on its grid, as inline styles are not allowed.
const place = (b: Box) => (el: HTMLElement | null) =>
  el?.style.setProperty("grid-area", `${b.y + 1} / ${b.x + 1} / span ${b.h} / span ${b.w}`);
// rows gives a thumbnail as many rows as its view's grid is tall.
const rows = (layout: readonly Box[]) => (el: HTMLElement | null) =>
  el?.style.setProperty(
    "grid-template-rows",
    `repeat(${Math.max(1, ...layout.map((b) => b.y + b.h))}, 1fr)`,
  );

const counted = (n: number, what: string) => `${n} ${what}${n === 1 ? "" : "s"}`;

// Card is a saved view: a thumbnail of its grid, coloured by panel kind, with a box to pick it
// for export, over its title, name and what it holds; clicking it opens it.
function Card(p: {
  v: Summary;
  picked: boolean;
  toggle: () => void;
  open: () => void;
  edit: () => void;
  exported: () => void;
}): ReactElement {
  const { v } = p;
  const kinds = [...new Set(v.layout.map((b) => b.kind))];
  const thumb = createElement(
    "div",
    { className: "vw-thumb", ref: rows(v.layout), "aria-hidden": true },
    v.layout.map((b, i) =>
      createElement("b", { key: i, className: `vw-k-${b.kind}`, ref: place(b) }),
    ),
  );
  const holds = [counted(v.panels, "panel"), v.variables > 0 && counted(v.variables, "variable")];
  return createElement(
    "article",
    { className: p.picked ? "vw-card picked" : "vw-card", "aria-label": v.title || v.name },
    createElement("button", { type: "button", className: "vw-open-card", onClick: p.open }, thumb),
    createElement("input", {
      type: "checkbox",
      className: "vw-pick",
      "aria-label": `Select ${v.name}`,
      checked: p.picked,
      onChange: p.toggle,
    }),
    createElement(
      "div",
      { className: "vw-card-body" },
      createElement(
        "button",
        { type: "button", className: "vw-card-title", onClick: p.open },
        v.title || v.name,
      ),
      createElement("code", null, v.name),
      createElement(
        "p",
        null,
        kinds.map((k) => createElement("i", { key: k, className: `vw-k-${k}`, title: k })),
        holds.filter(Boolean).join(" · "),
      ),
      createElement(
        "div",
        { className: "vw-card-acts" },
        button("Edit", p.edit),
        button("Export", p.exported),
      ),
    ),
  );
}

// Empty is the list with no views yet: what a view is, and the two ways to make one.
const Empty = ({ create }: { create: () => void }) =>
  createElement(
    "div",
    { className: "vw-empty" },
    createElement("h3", null, "No views yet"),
    createElement(
      "p",
      null,
      "A view is a page of panels over your logs: charts, counts, tables and SLOs, with variables to filter them.",
    ),
    createElement(
      "div",
      null,
      button("New view", create, true),
      button("Import YAML", () => navigate({ view: "views", mode: "import" })),
    ),
  );

// Bulk exports or clears the picked views.
const Bulk = (p: { client: DataFocalClient; picked: string[]; clear: () => void }) =>
  createElement(
    "div",
    { className: "vw-bulk", role: "group", "aria-label": "Selected views" },
    createElement("b", null, `${p.picked.length} selected`),
    button("Export YAML", () => exportViews(p.client, p.picked)),
    button("Clear", p.clear),
  );

// List is the saved views matching the search as cards, to open, edit or export; given a
// query, opening one adds it as a panel in the builder, as New view does.
function List({ client }: ViewProps): ReactElement {
  const { query } = useParams();
  const [search, setSearch] = useState("");
  const [picked, setPicked] = useState<string[]>([]);
  const req = search ? { query: search } : {};
  const list = useAnswer(search, async () => (await client.call("list_views", req)).data);
  const open = (name: string) =>
    navigate({ view: "views", name, ...(query && { mode: "edit" as const, query }) });
  const toggle = (name: string) =>
    setPicked(picked.includes(name) ? picked.filter((n) => n !== name) : [...picked, name]);
  const create = () => navigate({ view: "views", mode: "new", ...(query && { query }) });
  const card = (v: Summary) =>
    createElement(Card, {
      key: v.name,
      v,
      picked: picked.includes(v.name),
      toggle: () => toggle(v.name),
      open: () => open(v.name),
      edit: () => navigate({ view: "views", name: v.name, mode: "edit" }),
      exported: () => exportViews(client, [v.name]),
    });
  const cards = (l: ListViewsResponse) =>
    l.views.length > 0
      ? createElement("div", { className: "vw-cards" }, l.views.map(card))
      : search
        ? createElement("p", { className: "vw-hint", role: "status" }, "No views match.")
        : createElement(Empty, { create });
  const bulk =
    picked.length > 0 && createElement(Bulk, { client, picked, clear: () => setPicked([]) });
  const total = list instanceof Error || list === undefined ? undefined : list.views.length;
  return createElement(
    "div",
    { className: "views" },
    createElement(
      "header",
      null,
      createElement("h2", null, query ? `Add ${query} to a view` : "Views"),
      total !== undefined && !search && createElement("span", { className: "vw-count" }, total),
      createElement("input", {
        type: "search",
        "aria-label": "Search views",
        placeholder: "Search views",
        value: search,
        onChange: (e: Change) => setSearch(e.target.value),
      }),
      createElement(
        "div",
        null,
        button("Import", () => navigate({ view: "views", mode: "import" })),
        button("New view", create, true),
      ),
    ),
    bulk,
    createElement(Show<ListViewsResponse>, { answer: list, render: cards }),
  );
}

// useVars are the variables' values, from the URL, a default, the column's top value or All,
// undefined until each has one, and the bar choosing them.
function useVars(client: DataFocalClient, view: View, time: TimeSpec) {
  const params = useParams();
  const variables = view.variables ?? [];
  const top = async (group_by: string) => {
    const req = { selector: { time }, measure: "count", group_by, bins: "all", limit: 20 };
    return (await client.call("aggregate", req)).data.series.map((s) => s.key).filter(Boolean);
  };
  const answer = useAnswer(JSON.stringify([variables, time]), () =>
    Promise.all(variables.map((v) => top(v.column))),
  );
  const choices = Array.isArray(answer) ? answer : undefined;
  const valueOf = (v: Variable, i: number) =>
    params[`var-${v.name}`] ?? v.default ?? choices?.[i]?.[0] ?? (v.allowAll && choices && "*");
  const values: Record<string, string> = {};
  for (const [i, v] of variables.entries()) {
    const value = valueOf(v, i);
    if (value) {
      values[v.name] = value;
    }
  }
  const bar = variables.map((v, i) => {
    const onChange = (e: Change) =>
      navigate({
        view: "views",
        name: view.name,
        vars: { ...values, [v.name]: e.target.value },
        ...(params["panel"] !== undefined && { panel: params["panel"] }),
      });
    const options = [...new Set([v.allowAll ? "*" : "", values[v.name], ...(choices?.[i] ?? [])])]
      .filter((c) => c !== undefined && c !== "")
      .map((c) => createElement("option", { key: c, value: c }, c === "*" ? "All" : c));
    const select = createElement("select", { value: values[v.name] ?? "", onChange }, options);
    return createElement("label", { key: v.name }, `${v.name} `, select);
  });
  return { vars: variables.every((v) => v.name in values) ? values : undefined, bar };
}

// usePanelTime is the range panels read: pinned, or ending at now and resolved at each tick.
function usePanelTime(): { time: TimeSpec; now: number | undefined } {
  const [range] = useTimeRange();
  const pinned = useQueryRange();
  const tick = useTick();
  const at = (t: string) => new Date(resolve(t, tick)).toISOString();
  const ticking = { time: { from: at(range.from), to: at(range.to) }, now: tick };
  return range.to.startsWith("now") ? ticking : { time: pinned, now: undefined };
}

// Grid is the view's variables bar over its panels, each read on its own, or over the one
// panel the URL expands.
function Grid({ client, view }: { client: DataFocalClient; view: View }): ReactNode {
  const { panel } = useParams();
  const { time, now } = usePanelTime();
  const { vars, bar } = useVars(client, view, time);
  const variables = { key: "v", className: "vw-row", role: "group", "aria-label": "Variables" };
  if (panel !== undefined) {
    const expanded = { key: "x", client, view, index: Number(panel), time, now, vars };
    return [createElement("div", variables, bar), createElement(Expanded, expanded)];
  }
  const props = { client, view: view.name, time, now, vars };
  const panels = view.panels.map((panel, index) =>
    createElement(ViewPanel, { key: index, index, panel, ...props }),
  );
  return [
    createElement("div", variables, bar),
    createElement("div", { key: "g", className: "vw-grid" }, panels),
  ];
}

// Page is a saved view over the page's range, which opens on the view's own.
function Page({ client, name }: ViewProps & { name: string }): ReactElement {
  const { time } = useParams();
  const [, setRange] = useTimeRange();
  const got = useAnswer(name, async () => (await client.call("get_view", { name })).data);
  const opens = got instanceof Error || got === undefined || time ? undefined : got.view.time;
  useEffect(() => {
    if (opens) {
      setRange({ from: opens.from ?? "now-1h", to: opens.to ?? "now" });
    }
  }, [opens, setRange]);
  const actions = createElement(
    "div",
    null,
    button("Export", () => exportViews(client, [name])),
    button("Edit", () => navigate({ view: "views", name, mode: "edit" })),
  );
  const render = (g: GetViewResponse) => [
    createElement("header", { key: "h" }, createElement("h2", null, g.view.title), actions),
    time && createElement(Grid, { key: "g", client, view: g.view }),
  ];
  return createElement(
    "div",
    { className: "views" },
    createElement(Show<GetViewResponse>, { answer: got, render }),
  );
}

// ViewsView is the saved views' list, a view's page, its builder, and Import.
export function ViewsView({ client }: ViewProps): ReactElement {
  const { name, mode } = useParams();
  if (mode === "import") {
    return createElement(ImportForm, { client, onSaved: () => navigate({ view: "views" }) });
  }
  if (mode === "new" || (name && mode === "edit")) {
    const edited = mode === "edit" ? name : undefined;
    return createElement(Builder, { key: name ?? "", client, name: edited });
  }
  return name ? createElement(Page, { client, name }) : createElement(List, { client });
}
