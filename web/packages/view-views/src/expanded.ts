import type { DataFocalClient, GetViewResponse, TimeSpec } from "@datafocal/api";
import { navigate } from "@datafocal/shell";
import { button } from "@datafocal/ui";
import {
  createElement,
  type KeyboardEvent as KeyEvent,
  type ReactNode,
  useEffect,
  useState,
} from "react";
import { ViewPanel } from "./panel";

type View = GetViewResponse["view"];
type Change = { target: { value: string } };

// row is a grid unit's height in pixels with its gap, as panel.ts lays panels out.
const row = 72;

// rows is how many grid rows fill the window below the page's bars, at least min.
const rows = (min: number) => Math.max(min, Math.floor((window.innerHeight - 260) / row));

// useRows is how many grid rows fill the window, as it is resized.
function useRows(min: number): number {
  const [n, setN] = useState(() => rows(min));
  useEffect(() => {
    const resize = () => setN(rows(min));
    addEventListener("resize", resize);
    return () => removeEventListener("resize", resize);
  }, [min]);
  return n;
}

// useEscape runs close on Escape, unless it was typed into a field.
function useEscape(close: () => void): void {
  useEffect(() => {
    const key = (e: KeyboardEvent) => {
      const typing = e.target instanceof HTMLElement && e.target.closest("textarea, input, select");
      if (e.key === "Escape" && !typing) {
        close();
      }
    };
    addEventListener("keydown", key);
    return () => removeEventListener("keydown", key);
  }, [close]);
}

// QueryEditor edits a panel's query, run by Run or Ctrl+Enter; Reset goes back to the saved one.
function QueryEditor(p: { saved: string; run: (q: string) => void }): ReactNode {
  const [draft, setDraft] = useState(p.saved);
  const onKeyDown = (e: KeyEvent) => {
    if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) {
      e.preventDefault();
      p.run(draft);
    }
  };
  const reset = () => {
    setDraft(p.saved);
    p.run(p.saved);
  };
  return createElement(
    "div",
    { className: "vw-query" },
    createElement("textarea", {
      "aria-label": "Query",
      value: draft,
      rows: Math.min(6, Math.max(2, Math.ceil(draft.length / 120))),
      spellCheck: false,
      onChange: (e: Change) => setDraft(e.target.value),
      onKeyDown,
    }),
    createElement(
      "div",
      null,
      button("Run", () => p.run(draft), true),
      draft !== p.saved && button("Reset", reset),
    ),
  );
}

export interface ExpandedProps {
  readonly client: DataFocalClient;
  readonly view: View;
  readonly index: number;
  readonly time: TimeSpec;
  readonly now: number | undefined;
  readonly vars: Readonly<Record<string, string>> | undefined;
}

// Expanded is one of a view's panels alone, filling the window under the view's variables:
// its query can be changed and run here without changing the view, and Escape or Close
// goes back to the view with the same variables.
export function Expanded(p: ExpandedProps): ReactNode {
  const def = p.view.panels[p.index];
  const [query, setQuery] = useState(def?.query);
  const height = useRows(def?.grid.h ?? 4);
  const { name } = p.view;
  const close = () => navigate({ view: "views", name, vars: p.vars ?? {} });
  useEscape(close);
  if (!def) {
    return createElement("p", { className: "vw-hint", role: "status" }, `No panel ${p.index}`);
  }
  const panel = {
    ...def,
    ...(query !== undefined && { query }),
    grid: { x: 0, y: 0, w: 12, h: height },
  };
  const bar = createElement(
    "div",
    { key: "bar", className: "vw-expanded-bar" },
    button("Close", close),
  );
  const editor =
    def.query !== undefined &&
    createElement(QueryEditor, { key: "q", saved: def.query, run: setQuery });
  const drawn = createElement(ViewPanel, {
    // A new query reads afresh rather than drawing the last answer under it.
    key: query ?? "",
    client: p.client,
    view: name,
    index: p.index,
    panel,
    time: p.time,
    now: p.now,
    vars: p.vars,
    expanded: true,
  });
  return [bar, editor, createElement("div", { key: "g", className: "vw-grid vw-expanded" }, drawn)];
}
