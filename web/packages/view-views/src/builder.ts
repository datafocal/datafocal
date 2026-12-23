import type { DataFocalClient, TimeSpec } from "@datafocal/api";
import { DocTools, linkTo, navigate, useParams, useQueryRange } from "@datafocal/shell";
import { button, download, Failure, Show, useAnswer, useDryRun } from "@datafocal/ui";
import { createElement, type ReactElement, type ReactNode, useRef, useState } from "react";
import {
  type Grid,
  type Panel,
  PanelFields,
  type Variable,
  VariableFields,
  Yaml,
} from "./inspector";
import { ViewPanel } from "./panel";

// Doc is a View document as the builder edits it.
interface Doc {
  apiVersion: string;
  kind: string;
  metadata: { name: string; displayName?: string };
  spec: { time?: TimeSpec; variables?: Variable[]; panels: Panel[] };
}

// Picked is what the inspector shows: a panel, a variable, or the YAML.
type Picked = { panel: number } | { variable: number } | "yaml" | undefined;

type Update = (f: (d: Doc) => Doc) => void;

// unit is a grid row's height with the gap under it, as panel.ts sizes charts by.
const [unit, gap] = [70, 12];

const isDoc = (v: unknown): v is Doc => typeof v === "object" && v !== null && "spec" in v;
const slug = (t: string) =>
  t
    .toLowerCase()
    .match(/[a-z0-9]+/g)
    ?.join("-") ?? "";
const clamp = (v: number, lo: number, hi: number) => Math.max(lo, Math.min(hi, v));
const capital = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);

// kindOf is how a query added from elsewhere draws: its patterns, a metric over time, or lines.
const kindOf = (q: string) =>
  /\|\s*patterns\b/.test(q) ? "patterns" : /^\s*\w/.test(q) ? "timeseries" : "lines";

const bottom = (panels: readonly Panel[]) => Math.max(0, ...panels.map((p) => p.grid.y + p.grid.h));

// below is a new panel of kind and query, half the width, under the others.
const below = (panels: readonly Panel[], kind: string, query: string): Panel => ({
  kind,
  query,
  grid: { x: 0, y: bottom(panels), w: 6, h: 4 },
});

// added is doc with a panel of query q appended below the others, keeping their layout.
const added = (doc: Doc, q: string): Doc => {
  const panels = [...doc.spec.panels, below(doc.spec.panels, kindOf(q), q)];
  return { ...doc, spec: { ...doc.spec, panels } };
};

const fresh = (time: TimeSpec): Doc => ({
  apiVersion: "datafocal/v1",
  kind: "View",
  metadata: { name: "" },
  spec: { time, variables: [], panels: [] },
});

// replaced is items with the one at i changed by v, or with a null v left out.
const replaced = <T>(items: readonly T[], i: number, v: Partial<T> | null): T[] =>
  items.flatMap((x, j) => (j !== i ? [x] : v ? [{ ...x, ...v }] : []));

const overlaps = (a: Grid, b: Grid) =>
  a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

// settled is panels with panel i at grid g, and each other panel it lands on moved down, top
// first, until nothing overlaps.
function settled(panels: readonly Panel[], i: number, g: Grid): Panel[] {
  const placed = [g];
  const order = panels.map((p, j) => [p, j] as const).filter(([, j]) => j !== i);
  order.sort(([a], [b]) => a.grid.y - b.grid.y || a.grid.x - b.grid.x);
  const out = [...panels];
  const moved = panels[i];
  if (moved) {
    out[i] = { ...moved, grid: g };
  }
  for (const [p, j] of order) {
    const at = { ...p.grid };
    while (placed.some((q) => overlaps(q, at))) {
      at.y++;
    }
    placed.push(at);
    out[j] = { ...p, grid: at };
  }
  return out;
}

const setPanels = (set: Update, f: (p: Panel[]) => Panel[]) =>
  set((d) => ({ ...d, spec: { ...d.spec, panels: f(d.spec.panels) } }));
const setVars = (set: Update, f: (v: Variable[]) => Variable[]) =>
  set((d) => ({ ...d, spec: { ...d.spec, variables: f(d.spec.variables ?? []) } }));

// moved is start moved, or resized, by dx columns and dy rows, kept on the grid.
const moved = (start: Grid, how: "move" | "size", dx: number, dy: number): Grid =>
  how === "move"
    ? { ...start, x: clamp(start.x + dx, 0, 12 - start.w), y: Math.max(0, start.y + dy) }
    : { ...start, w: clamp(start.w + dx, 1, 12 - start.x), h: Math.max(1, start.h + dy) };

// useGrab moves or resizes panel i as the pointer that pressed its title or its corner moves
// over the canvas, a column or a row at a time.
function useGrab(set: Update) {
  const canvas = useRef<HTMLDivElement>(null);
  const grab = (i: number, start: Grid) => (e: PointerEvent, how: "move" | "size") => {
    const el = canvas.current;
    const onTitle = e.target instanceof Element && e.target.closest("h3") !== null;
    if (!el || (how === "move" && !onTitle)) {
      return;
    }
    e.preventDefault();
    const column = (el.clientWidth - gap) / 12;
    const [x0, y0] = [e.clientX, e.clientY];
    const follow = (m: PointerEvent) => {
      const [dx, dy] = [Math.round((m.clientX - x0) / column), Math.round((m.clientY - y0) / unit)];
      setPanels(set, (ps) => settled(ps, i, moved(start, how, dx, dy)));
    };
    addEventListener("pointermove", follow);
    addEventListener("pointerup", () => removeEventListener("pointermove", follow), { once: true });
  };
  return { canvas, grab };
}

interface Common {
  readonly doc: Doc;
  readonly set: Update;
  readonly picked: Picked;
  readonly pick: (p: Picked) => void;
}

const pickedPanel = (p: Picked) => (typeof p === "object" && "panel" in p ? p.panel : -1);
const pickedVar = (p: Picked) => (typeof p === "object" && "variable" in p ? p.variable : -1);

// Canvas is the view's grid, each panel previewed with each variable at its default, else
// All: a panel is selected by clicking it, moved by its title and resized by its corner.
function Canvas(
  p: Common & { client: DataFocalClient; time: TimeSpec; changed: ReadonlySet<number> },
): ReactElement {
  const { doc, set } = p;
  const { canvas, grab } = useGrab(set);
  const vars = Object.fromEntries(
    (doc.spec.variables ?? []).map((v) => [v.name, v.default ?? "*"]),
  );
  const panels = doc.spec.panels.map((panel, index) =>
    createElement(ViewPanel, {
      key: index,
      client: p.client,
      view: doc.metadata.name,
      index,
      panel: { ...panel, title: panel.title ?? panel.slo ?? panel.query ?? "" },
      time: p.time,
      now: undefined,
      vars,
      edit: {
        selected: index === pickedPanel(p.picked),
        added: p.changed.has(index),
        select: () => p.pick({ panel: index }),
        grab: grab(index, panel.grid),
      },
    }),
  );
  const add = () => {
    setPanels(set, (ps) => [...ps, below(ps, "timeseries", "")]);
    p.pick({ panel: doc.spec.panels.length });
  };
  return createElement(
    "div",
    { ref: canvas, className: "vw-grid vw-canvas" },
    panels,
    createElement("button", { type: "button", className: "vw-add", onClick: add }, "Add panel"),
  );
}

// Variables are the view's variables as chips that select them, and one adding a variable.
function Variables(p: Common): ReactElement {
  const vars = p.doc.spec.variables ?? [];
  const add = () => {
    setVars(p.set, (vs) => [...vs, { name: "", column: "" }]);
    p.pick({ variable: vars.length });
  };
  const chip = (v: Variable, i: number) =>
    createElement(
      "button",
      {
        key: i,
        type: "button",
        className: "vw-chip",
        "aria-pressed": i === pickedVar(p.picked),
        onClick: () => p.pick({ variable: i }),
      },
      createElement("b", null, v.name || "unnamed"),
      v.column && ` · ${v.column}`,
    );
  return createElement(
    "div",
    { className: "vw-vars", role: "group", "aria-label": "Variables" },
    createElement("span", { className: "vw-label" }, "Variables"),
    vars.map(chip),
    createElement(
      "button",
      { type: "button", className: "vw-chip vw-new", onClick: add },
      "Add variable",
    ),
  );
}

// changedPanels are the indexes of after's panels that before has no copy of.
function changedPanels(before: Doc, after: Doc): Set<number> {
  const was = new Set(before.spec.panels.map((x) => JSON.stringify(x)));
  return new Set(after.spec.panels.flatMap((x, i) => (was.has(JSON.stringify(x)) ? [] : [i])));
}

// useCheck is the querier's check of doc, which normalizes it to YAML, and whether its
// definitions can be saved in place.
function useCheck(client: DataFocalClient, doc: Doc) {
  const content = JSON.stringify(doc);
  const dry = useDryRun(client, doc.metadata.name ? content : null);
  const writable = useAnswer(
    "writable",
    async () => (await client.call("list_slos", {})).data.writable,
  );
  const checked = dry instanceof Error || dry === undefined ? undefined : dry;
  const errors = checked?.documents.flatMap((d) => (d.error ? [d.error] : [])) ?? [];
  return { content, checked, errors, writable };
}
type Check = ReturnType<typeof useCheck>;

const readOnly =
  "This querier's definitions are read-only (mounted image). Export the file and commit it to your definitions.";

// Save saves the checked view and opens it, or where the definitions are read-only exports it.
function Save(p: { client: DataFocalClient; doc: Doc; check: Check }): ReactNode {
  const { client, doc, check } = p;
  const [failed, setFailed] = useState<Error>();
  const name = doc.metadata.name;
  if (check.writable === false) {
    const file = check.checked?.content ?? "";
    return [
      button("Export", () => download(`${name}.yaml`, file), true),
      createElement("p", { key: "r", role: "note", className: "vw-hint" }, readOnly),
    ];
  }
  const ready = name !== "" && check.checked !== undefined && check.errors.length === 0;
  const save = () =>
    void client
      .call("import_definitions", { content: check.content, dry_run: false })
      .then(() => navigate({ view: "views", name }), setFailed);
  return [
    createElement(
      "button",
      { key: "s", type: "button", className: "tbtn slo-primary", disabled: !ready, onClick: save },
      "Save",
    ),
    failed && createElement(Failure, { key: "f", what: "Save failed", message: failed.message }),
  ];
}

// Header is the view's title and name, whether it has changed, and Cancel, YAML and Save; the
// name of a new view follows its title until it is typed.
// maxDraft is the most a draft link carries, past which a view is too large to share as one.
const maxDraft = 8000;

// Share copies a link that opens the builder on this unsaved view, over the same range.
function Share({ doc }: { doc: Doc }): ReactElement {
  const [copied, setCopied] = useState(false);
  const draft = JSON.stringify(doc);
  const large = encodeURIComponent(draft).length > maxDraft;
  const copy = () =>
    void navigator.clipboard
      .writeText(linkTo({ view: "views", mode: "new", draft }))
      .then(() => setCopied(true));
  return createElement(
    "button",
    {
      type: "button",
      className: "tbtn",
      disabled: large,
      title: large
        ? "This view is too large to share as a link. Save it, or export its YAML."
        : "Copy a link that opens this unsaved view",
      onClick: copy,
      onBlur: () => setCopied(false),
    },
    copied ? "Link copied" : "Share",
  );
}

function Header(
  p: Common & { client: DataFocalClient; saved: boolean; dirty: boolean; check: Check },
): ReactElement {
  const { doc, set } = p;
  const [named, setNamed] = useState(p.saved);
  const meta = (m: Partial<Doc["metadata"]>) =>
    set((d) => ({ ...d, metadata: { ...d.metadata, ...m } }));
  const title = (t: string) => meta({ displayName: t, ...(!named && { name: slug(t) }) });
  const rename = (name: string) => (setNamed(true), meta({ name }));
  const name = p.saved
    ? createElement("code", { className: "vw-name" }, doc.metadata.name)
    : createElement("input", {
        className: "vw-name",
        "aria-label": "Name",
        placeholder: "name",
        value: doc.metadata.name,
        onChange: (e: { target: { value: string } }) => rename(e.target.value),
      });
  const cancel = () =>
    navigate(p.saved ? { view: "views", name: doc.metadata.name } : { view: "views" });
  const yaml = createElement(
    "button",
    {
      type: "button",
      className: "tbtn",
      "aria-pressed": p.picked === "yaml",
      onClick: () => p.pick(p.picked === "yaml" ? undefined : "yaml"),
    },
    "YAML",
  );
  return createElement(
    "header",
    { className: "vw-head" },
    createElement("input", {
      className: "vw-title",
      "aria-label": "Title",
      placeholder: "Untitled view",
      value: doc.metadata.displayName ?? "",
      onChange: (e: { target: { value: string } }) => title(e.target.value),
    }),
    name,
    p.dirty && createElement("span", { className: "vw-dirty" }, "Unsaved changes"),
    createElement(
      "div",
      null,
      button("Cancel", cancel),
      p.dirty && createElement(Share, { doc }),
      yaml,
      createElement(Save, { client: p.client, doc, check: p.check }),
    ),
  );
}

// PanelSide is the inspector for panel i, with the check's error about it.
function PanelSide(p: Common & { i: number; fields: readonly string[]; check: Check }): ReactNode {
  const { doc, set, i } = p;
  const panel = doc.spec.panels[i];
  if (!panel) {
    return null;
  }
  const mark = `spec.panels[${i}]`;
  const error = p.check.errors.find((e) => e.includes(mark));
  return createElement(PanelFields, {
    panel,
    vars: doc.spec.variables ?? [],
    fields: p.fields,
    error: error && capital(error.slice(error.indexOf(mark))),
    edit: (v) => setPanels(set, (ps) => replaced(ps, i, v)),
    duplicate: () => {
      setPanels(set, (ps) => [...ps, { ...panel, grid: { ...panel.grid, y: bottom(ps) } }]);
      p.pick({ panel: doc.spec.panels.length });
    },
    remove: () => (setPanels(set, (ps) => replaced(ps, i, null)), p.pick(undefined)),
  });
}

// Side is the inspector for what is picked, or a hint to pick something.
function Side(p: Common & { fields: readonly string[]; check: Check }): ReactNode {
  const { doc, set, picked } = p;
  if (picked === "yaml") {
    return createElement(Yaml, { content: p.check.checked?.content });
  }
  if (pickedPanel(picked) >= 0) {
    return createElement(PanelSide, { ...p, i: pickedPanel(picked) });
  }
  const i = pickedVar(picked);
  const variable = (doc.spec.variables ?? [])[i];
  if (variable) {
    return createElement(VariableFields, {
      variable,
      fields: p.fields,
      edit: (v) => setVars(set, (vs) => replaced(vs, i, v)),
      remove: () => (setVars(set, (vs) => replaced(vs, i, null)), p.pick(undefined)),
    });
  }
  return createElement(
    "aside",
    { className: "vw-insp vw-hint" },
    "Select a panel or a variable to edit it. Drag a panel's title to move it, and its corner to resize it.",
  );
}

// Body is the builder over a loaded document; added says the last panel was added from a query
// and drafted that the document came from a link, both unsaved.
function Body(p: {
  client: DataFocalClient;
  loaded: Doc;
  saved: boolean;
  added: boolean;
  drafted: boolean;
  fields: readonly string[];
  time: TimeSpec;
}): ReactElement {
  const { client, loaded } = p;
  const [doc, setDoc] = useState(loaded);
  const last = loaded.spec.panels.length - 1;
  const [picked, pick] = useState<Picked>(p.added ? { panel: last } : undefined);
  const [before, setBefore] = useState<Doc>();
  const set: Update = (f) => setDoc(f);
  const check = useCheck(client, doc);
  const dirty = p.added || p.drafted || JSON.stringify(doc) !== JSON.stringify(loaded);
  const common = { doc, set, picked, pick };
  const unscoped = check.errors.filter((e) => !e.includes("spec.panels["));
  const alert = (e: string) =>
    createElement("p", { key: e, className: "vw-err", role: "alert" }, capital(e));
  const changed = before ? changedPanels(before, doc) : new Set<number>();
  return createElement(
    "div",
    { className: "views vw-builder" },
    createElement(Header, { ...common, client, saved: p.saved, dirty, check }),
    createElement(DocTools, {
      kind: "View",
      doc,
      fields: p.fields,
      time: p.time,
      set: (next: unknown) => isDoc(next) && setDoc(next),
      changed: (b: unknown) => setBefore(isDoc(b) ? b : undefined),
    }),
    unscoped.map(alert),
    !doc.metadata.name &&
      createElement("p", { className: "vw-hint" }, "Title the view to check and save it."),
    createElement(Variables, common),
    createElement(
      "div",
      { className: "vw-work" },
      createElement(Canvas, { ...common, client, time: p.time, changed }),
      createElement(Side, { ...common, fields: p.fields, check }),
    ),
  );
}

// Builder edits a view on its own grid: a new one without name, from the draft param when
// given, or the named one, with the query param appended as a panel when given.
export function Builder(p: { client: DataFocalClient; name: string | undefined }): ReactElement {
  const { client, name } = p;
  const { query, draft } = useParams();
  const time = useQueryRange();
  const loaded = useAnswer(name ?? draft ?? "", async () => {
    const got: unknown = name
      ? (await client.call("get_view", { name })).data.document
      : draft && JSON.parse(draft);
    const doc = isDoc(got) ? got : fresh(time);
    return query ? added(doc, query) : doc;
  });
  const fields = useAnswer(JSON.stringify(time), async () =>
    (await client.call("rank_fields", { selector: { time } })).data.fields.map((f) => f.name),
  );
  return createElement(Show<Doc>, {
    answer: loaded,
    render: (doc) =>
      createElement(Body, {
        client,
        loaded: doc,
        saved: !!name,
        added: !!query,
        drafted: !name && !!draft,
        fields: Array.isArray(fields) ? fields : [],
        time,
      }),
  });
}
