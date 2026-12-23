import type { ToolCall } from "@datafocal/api";
import { suggest, tokenize } from "@datafocal/query";
import { InputError, type QueryInput, queryInputs, useQueryRange } from "@datafocal/shell";
import { Show } from "@datafocal/ui";
import { compile, isPlain, terms } from "./search";
import { createElement, type ReactElement, type ReactNode, useId, useState } from "react";

export interface QueryBarProps {
  readonly query: string;
  // fields are the field names autocomplete offers, best first.
  readonly fields: readonly string[];
  readonly call: ToolCall | undefined;
  readonly error: Error | undefined;
  readonly onRun: (q: string) => void;
}

// faultAt is the offset the querier's parse error points at, which it writes as "at offset N".
function faultAt(e: Error | undefined): number | undefined {
  const m = e && /at offset (\d+)/.exec(e.message);
  return m ? Number(m[1]) : undefined;
}

// plainKinds are the highlight classes of a plain search's terms.
const plainKinds = { text: "q-text", field: "q-label", not: "q-not", or: "q-op", error: "q-fault" };

// PlainHighlight is a plain search's terms by kind, an unclosed phrase underlined.
function PlainHighlight({ q }: { q: string }): ReactElement {
  const parts: ReactNode[] = [];
  let at = 0;
  for (const t of terms(q)) {
    parts.push(
      q.slice(at, t.start),
      createElement(
        "span",
        { key: t.start, className: plainKinds[t.kind] },
        q.slice(t.start, t.end),
      ),
    );
    at = t.end;
  }
  parts.push(q.slice(at));
  return createElement("pre", { "aria-hidden": true }, parts);
}

// Highlight is q's tokens by kind, underlining the token at fault, or the end of q past it.
function Highlight({ q, fault }: { q: string; fault: number | undefined }): ReactElement {
  if (isPlain(q)) {
    return createElement(PlainHighlight, { q });
  }
  const parts: ReactNode[] = [];
  let at = 0;
  let marked = fault === undefined;
  for (const t of tokenize(q)) {
    const faulty = !marked && t.end > (fault ?? 0);
    marked ||= faulty;
    parts.push(
      q.slice(at, t.start),
      createElement(
        "span",
        { key: t.start, className: faulty ? `q-${t.kind} q-fault` : `q-${t.kind}` },
        q.slice(t.start, t.end),
      ),
    );
    at = t.end;
  }
  parts.push(
    q.slice(at),
    !marked && createElement("span", { key: "end", className: "q-fault" }, " "),
  );
  return createElement("pre", { "aria-hidden": true }, parts);
}

// plainSuggest completes the word before cursor in a plain search to a field name and ":".
function plainSuggest(q: string, cursor: number, fields: readonly string[]): readonly string[] {
  const partial = /(?:^|\s)-?([A-Za-z_][\w.]*)$/.exec(q.slice(0, cursor))?.[1] ?? "";
  return partial === ""
    ? []
    : fields.filter((f) => f.startsWith(partial) && f !== partial).map((f) => `${f}:`);
}

// Ran is what the query ran as: a plain search's LogQL, or LogQL's tool call.
function Ran({ query, call }: { query: string; call: ToolCall | undefined }): ReactElement | null {
  if (isPlain(query)) {
    return createElement("p", { className: "q-call" }, `LogQL ${compile(query)}`);
  }
  return call
    ? createElement("p", { className: "q-call" }, `${call.tool} ${JSON.stringify(call.args)}`)
    : null;
}

// BoxProps are a bar's, with what leads the box, what replaces its line underneath, and the
// text it starts from.
interface BoxProps extends QueryBarProps {
  readonly lead: ReactNode;
  readonly below: ReactNode;
  readonly initial: string;
}

// QueryBox edits and runs a LogQL query, with the tool call it compiled to, the error it
// failed with, or what a mistyped comparison meant, as one line underneath.
function QueryBox(p: BoxProps): ReactElement {
  const { query, fields, call, error, onRun } = p;
  const [q, setQ] = useState(p.initial);
  const [cursor, setCursor] = useState(query.length);
  const list = useId();
  const head = q.slice(0, cursor).replace(/[A-Za-z_][\w.]*$/, "");
  const words = isPlain(q) ? plainSuggest(q, cursor, fields) : suggest(q, cursor, fields);
  const hint = isPlain(q) ? terms(q).find((t) => t.hint)?.hint : undefined;
  const edit = (e: { currentTarget: HTMLInputElement }) => {
    setQ(e.currentTarget.value);
    setCursor(e.currentTarget.selectionStart ?? e.currentTarget.value.length);
  };
  return createElement(
    "form",
    {
      className: "qbar",
      onSubmit: (e: { preventDefault: () => void }) => {
        e.preventDefault();
        onRun(q);
      },
    },
    createElement(
      "div",
      { className: "q-row" },
      p.lead,
      createElement(
        "div",
        { className: "q-in" },
        createElement(Highlight, { q, fault: q === query ? faultAt(error) : undefined }),
        createElement("input", {
          value: q,
          list,
          spellCheck: false,
          "aria-label": "Query",
          placeholder:
            'Search: timeout -healthz service:querier level:error "pool exhausted" · or LogQL {…}',
          onChange: edit,
          onSelect: edit,
        }),
      ),
    ),
    createElement(
      "datalist",
      { id: list },
      words.map((w) => createElement("option", { key: w, value: head + w + q.slice(cursor) })),
    ),
    p.below ??
      (hint
        ? createElement("p", { className: "q-call q-hint" }, hint)
        : error
          ? createElement(
              "div",
              { className: "q-call" },
              createElement(Show, { answer: error, render: () => null }),
            )
          : createElement(Ran, { query, call })),
  );
}

// Made is a query an input wrote: its note, the query before it, and the input and text.
interface Made {
  readonly note: string;
  readonly query: string;
  readonly previous: string;
  readonly input: number;
  readonly text: string;
}

// Alert says why an input gave no query, offering the draft it had to finish by hand.
function Alert(p: { failed: Error; edit: (draft: string) => void }): ReactElement {
  const o = p.failed instanceof InputError ? p.failed.options : {};
  return createElement(
    "div",
    { className: o.notice ? "q-alert notice" : "q-alert", role: o.notice ? "status" : "alert" },
    createElement("p", null, createElement("b", null, p.failed.message)),
    o.detail && createElement("p", null, o.detail),
    o.draft && createElement("pre", null, o.draft),
    o.draft !== undefined &&
      createElement(
        "button",
        { type: "button", className: "tbtn", onClick: () => p.edit(o.draft ?? "") },
        "Edit query",
      ),
  );
}

// useInputs runs the text of the extensions' input i, holding the query it made, or why not.
function useInputs(p: QueryBarProps) {
  const time = useQueryRange();
  const [input, setInput] = useState(-1);
  const [text, setText] = useState("");
  const [seed, setSeed] = useState<string>();
  const [made, setMade] = useState<Made>();
  const [failed, setFailed] = useState<Error>();
  const [running, setRunning] = useState<AbortController>();
  const run = () => {
    const into = queryInputs()[input];
    if (!into || text.trim() === "" || running) {
      return;
    }
    const c = new AbortController();
    setRunning(c);
    setFailed(undefined);
    into
      .run(text, { time, fields: p.fields, signal: c.signal })
      .then(
        (r) => {
          if (!c.signal.aborted) {
            setMade({ note: r.note ?? "", query: r.query, previous: p.query, input, text });
            setInput(-1);
            setSeed(undefined);
            p.onRun(r.query);
          }
        },
        (e: unknown) =>
          c.signal.aborted || setFailed(e instanceof Error ? e : new Error(String(e))),
      )
      .finally(() => setRunning((r) => (r === c ? undefined : r)));
  };
  const cancel = () => (running?.abort(), setRunning(undefined));
  const pick = (i: number) => (setInput(i), setFailed(undefined));
  const edit = (draft: string) => (setFailed(undefined), setInput(-1), setSeed(draft));
  const undo = (m: Made) => (setMade(undefined), p.onRun(m.previous));
  const back = (m: Made) => (setMade(undefined), setInput(m.input), setText(m.text));
  return { input, text, setText, seed, made, failed, running, run, cancel, pick, edit, undo, back };
}

const link = (text: string, onClick: () => void) =>
  createElement("button", { type: "button", className: "x-link", onClick }, text);

type Inputs = ReturnType<typeof useInputs>;

// Modes switches between the query and each extension's input.
function Modes({ inputs, s }: { inputs: readonly QueryInput[]; s: Inputs }): ReactElement {
  const choice = (i: number, label: string) =>
    createElement(
      "button",
      { key: i, type: "button", "aria-pressed": s.input === i, onClick: () => s.pick(i) },
      label,
    );
  return createElement(
    "div",
    { className: "q-modes", role: "group", "aria-label": "Input" },
    choice(-1, "Query"),
    inputs.map((x, i) => choice(i, x.icon ? `${x.icon} ${x.label}` : x.label)),
  );
}

// Below is why the input failed, or the note on the query it made, while that query shows.
function Below(p: { inputs: readonly QueryInput[]; s: Inputs; query: string }): ReactNode {
  const { s } = p;
  if (s.failed) {
    return createElement(Alert, { failed: s.failed, edit: s.edit });
  }
  const made = s.made;
  if (!made || made.query !== p.query) {
    return undefined;
  }
  const icon = p.inputs[made.input]?.icon;
  return createElement(
    "p",
    { className: "q-note" },
    icon && `${icon} `,
    made.note,
    " ",
    link("Undo", () => s.undo(made)),
    " · ",
    link("Edit", () => s.back(made)),
  );
}

// TextForm is an input's text, run on submit.
function TextForm(p: { into: QueryInput; s: Inputs; lead: ReactNode; below: ReactNode }) {
  const { into, s } = p;
  return createElement(
    "form",
    {
      className: "qbar",
      onSubmit: (e: { preventDefault: () => void }) => (e.preventDefault(), s.run()),
    },
    createElement(
      "div",
      { className: "q-row" },
      p.lead,
      createElement(
        "div",
        { className: "q-in q-text" },
        createElement("input", {
          value: s.text,
          "aria-label": into.label,
          placeholder: into.placeholder,
          disabled: s.running !== undefined,
          onChange: (e: { target: { value: string } }) => s.setText(e.target.value),
        }),
      ),
      s.running &&
        createElement(
          "span",
          { className: "q-running", role: "status" },
          "Running… ",
          link("Cancel", s.cancel),
        ),
    ),
    p.below,
  );
}

// QueryBar is the query box, and where an extension adds inputs, a switch between the query
// and each input, whose text becomes the query, with a note on it and Undo.
export function QueryBar(p: QueryBarProps): ReactElement {
  const inputs = queryInputs();
  const s = useInputs(p);
  const lead = inputs.length > 0 && createElement(Modes, { inputs, s });
  const below = createElement(Below, { inputs, s, query: p.query });
  const into = inputs[s.input];
  if (into) {
    return createElement(TextForm, { into, s, lead, below });
  }
  const initial = s.seed ?? p.query;
  const shown = s.failed || (s.made && s.made.query === p.query) ? below : undefined;
  return createElement(QueryBox, {
    key: `${p.query}\n${initial}`,
    ...p,
    lead,
    below: shown,
    initial,
  });
}
