import { suggest } from "@datafocal/query";
import { button, Choices, QueryField } from "@datafocal/ui";
import { createElement, type ReactElement, type ReactNode, useId } from "react";

// The builder's side panel: the selected panel's or variable's fields, or the view's YAML.

export interface Grid {
  x: number;
  y: number;
  w: number;
  h: number;
}
export interface Panel {
  title?: string | undefined;
  kind: string;
  query?: string;
  slo?: string;
  grid: Grid;
}
export interface Variable {
  name: string;
  column: string;
  default?: string | undefined;
  allowAll?: boolean;
}

// kinds are each panel kind's label and value.
const kinds: readonly (readonly [string, string])[] = [
  ["Time series", "timeseries"],
  ["Stat", "stat"],
  ["Table", "table"],
  ["Lines", "lines"],
  ["Patterns", "patterns"],
  ["SLO", "slo"],
];
const heights: readonly (readonly [string, number])[] = [
  ["Short", 2],
  ["Medium", 4],
  ["Tall", 6],
];

type Change = { target: { value: string } };

// field is a labelled text input, offering the datalist named list.
const field = (label: string, value: string, set: (v: string) => void, list?: string) =>
  createElement(
    "label",
    { key: label },
    createElement("span", null, label),
    createElement("input", {
      type: "text",
      value,
      list,
      onChange: (e: Change) => set(e.target.value),
    }),
  );

// choice is a group of buttons, the one at value pressed.
function choice<T>(
  label: string,
  options: readonly (readonly [string, T])[],
  value: T,
  set: (v: T) => void,
): ReactElement {
  return createElement(
    "div",
    { key: label },
    createElement("span", { className: "vw-label" }, label),
    createElement(
      "div",
      { className: "vw-choice", role: "group", "aria-label": label },
      options.map(([text, v]) =>
        createElement(
          "button",
          { key: text, type: "button", "aria-pressed": v === value, onClick: () => set(v) },
          text,
        ),
      ),
    ),
  );
}

// widthPicker is the panel's width as the columns of twelve it spans, each column choosing it.
const widthPicker = (w: number, set: (w: number) => void) =>
  createElement(
    "div",
    { key: "w" },
    createElement("span", { className: "vw-label" }, `Width · ${w} of 12`),
    createElement(
      "div",
      { className: "vw-cols", role: "group", "aria-label": "Width" },
      Array.from({ length: 12 }, (_, i) =>
        createElement("button", {
          key: i,
          type: "button",
          "aria-label": `${i + 1} columns`,
          "aria-pressed": i < w,
          onClick: () => set(i + 1),
        }),
      ),
    ),
  );

const head = (title: string, ...actions: ReactNode[]) =>
  createElement("header", null, createElement("h4", null, title), ...actions);

// PanelFields are a panel's kind, title, query or SLO, width and height; vars are the
// variables a query's value may name, fields the fields it completes to.
export function PanelFields(p: {
  panel: Panel;
  vars: readonly Variable[];
  fields: readonly string[];
  error: string | undefined;
  edit: (v: Partial<Panel>) => void;
  duplicate: () => void;
  remove: () => void;
}): ReactElement {
  const { panel, edit } = p;
  const words = (q: string, cursor: number) =>
    /!?=\s*$/.test(q.slice(0, cursor))
      ? p.vars.map((v) => `"$${v.name}"`)
      : suggest(q, cursor, p.fields);
  const size = (g: Partial<Grid>) => edit({ grid: { ...panel.grid, ...g } });
  const source =
    panel.kind === "slo"
      ? field("SLO", panel.slo ?? "", (slo) => edit({ slo }))
      : createElement(
          "label",
          { key: "q" },
          createElement("span", null, "Query"),
          createElement(QueryField, {
            value: panel.query ?? "",
            words,
            set: (q) => edit({ query: q }),
          }),
        );
  return createElement(
    "aside",
    { className: "vw-insp", "aria-label": "Panel" },
    head("Panel", button("Duplicate", p.duplicate), button("Remove", p.remove)),
    choice("Kind", kinds, panel.kind, (kind) => edit({ kind })),
    field("Title", panel.title ?? "", (t) => edit({ title: t || undefined })),
    source,
    p.error && createElement("p", { className: "vw-err", role: "alert" }, p.error),
    widthPicker(panel.grid.w, (w) => size({ w, x: Math.min(panel.grid.x, 12 - w) })),
    choice("Height", heights, panel.grid.h, (h) => size({ h })),
  );
}

// VariableFields are a variable's name, column, default and whether it offers All.
export function VariableFields(p: {
  variable: Variable;
  fields: readonly string[];
  edit: (v: Partial<Variable>) => void;
  remove: () => void;
}): ReactElement {
  const { variable: v, edit } = p;
  const columns = useId();
  return createElement(
    "aside",
    { className: "vw-insp", "aria-label": "Variable" },
    head("Variable", button("Remove", p.remove)),
    createElement(Choices, { id: columns, choices: p.fields.map((value) => ({ value })) }),
    field("Name", v.name, (name) => edit({ name })),
    field("Column", v.column, (column) => edit({ column }), columns),
    field("Default", v.default ?? "", (d) => edit({ default: d || undefined })),
    createElement(
      "label",
      { className: "vw-check" },
      createElement("input", {
        type: "checkbox",
        checked: v.allowAll === true,
        onChange: () => edit({ allowAll: !v.allowAll }),
      }),
      "Offer All",
    ),
  );
}

// Yaml is the view as the querier would save it.
export function Yaml(p: { content: string | undefined }): ReactElement {
  const copy = () => void navigator.clipboard.writeText(p.content ?? "");
  return createElement(
    "aside",
    { className: "vw-insp", "aria-label": "YAML" },
    head("YAML", button("Copy", copy)),
    createElement("pre", { className: "vw-yaml" }, p.content ?? "Checking…"),
  );
}
