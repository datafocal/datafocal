import type { TimeSpec } from "@datafocal/api";
import { createElement, type ReactElement, useState } from "react";
import { type DocKind, docTools } from "./url";

// DocTools are the extensions' tools for a builder's document of kind, with the note on the
// last change one made and Undo, which puts the document back; changed hears both.
export function DocTools(p: {
  kind: DocKind;
  doc: unknown;
  fields: readonly string[];
  time: TimeSpec;
  set: (next: unknown) => void;
  changed?: (before: unknown) => void;
}): ReactElement | null {
  const [last, setLast] = useState<{ note: string; before: unknown }>();
  const tools = docTools(p.kind);
  if (tools.length === 0) {
    return null;
  }
  const replace = (next: unknown, note: string) => {
    setLast({ note, before: p.doc });
    p.set(next);
    p.changed?.(p.doc);
  };
  const undo = () => {
    if (last) {
      p.set(last.before);
      setLast(undefined);
      p.changed?.(undefined);
    }
  };
  const props = { doc: p.doc, replace, fields: p.fields, time: p.time };
  return createElement(
    "div",
    { className: "doc-tools" },
    tools.map((t, i) => createElement(t.tool, { key: i, ...props })),
    last &&
      createElement(
        "p",
        { className: "doc-note", role: "status" },
        last.note,
        " ",
        createElement("button", { type: "button", className: "x-link", onClick: undo }, "Undo"),
      ),
  );
}
