import { defaultKeymap, history, historyKeymap, indentWithTab } from "@codemirror/commands";
import { bracketMatching, HighlightStyle, StreamLanguage, syntaxHighlighting } from "@codemirror/language";
import { Compartment, EditorState } from "@codemirror/state";
import { EditorView, highlightActiveLine, keymap, lineNumbers, placeholder } from "@codemirror/view";
import { tags } from "@lezer/highlight";
import { useEffect, useRef } from "react";

const GOOSEFILE_KEYWORDS = new Set([
  "version",
  "include",
  "defaults",
  "limits",
  "catalogs",
  "profiles",
  "auth",
  "tables",
  "views",
  "use",
  "uri",
  "type",
  "format",
  "read_only",
  "sql",
  "env",
  "file",
  "literal",
  "true",
  "false",
  "null",
]);

const GOOSEFILE_TYPES = new Set([
  "iceberg",
  "parquet",
  "delta",
  "lance",
  "csv",
  "json",
  "jsonl",
  "s3",
  "gcs",
  "azure",
  "http",
  "https",
  "local",
  "memory",
  "rest",
  "glue",
  "unity",
  "polaris",
  "nessie",
  "aws",
  "gcp",
  "bearer",
  "oauth",
  "static",
  "auto",
  "interactive",
  "batch",
]);

const goosefileLanguage = StreamLanguage.define({
  token(stream) {
    if (stream.eatSpace()) return null;

    if (stream.match(/^#.*$/)) {
      return "comment";
    }

    const ch = stream.peek();
    if (ch === '"' || ch === "'") {
      const quote = stream.next();
      let escaped = false;
      while (!stream.eol()) {
        const next = stream.next();
        if (escaped) {
          escaped = false;
        } else if (next === "\\") {
          escaped = true;
        } else if (next === quote) {
          break;
        }
      }
      return "string";
    }

    if (stream.match(/^-?\d+(?:\.\d+)?\b/)) {
      return "number";
    }

    if (stream.match(/^[A-Za-z_][\w.-]*/)) {
      const word = stream.current();
      const lower = word.toLowerCase();
      if (GOOSEFILE_KEYWORDS.has(lower.split(".")[0])) return "keyword";
      if (GOOSEFILE_TYPES.has(lower)) return "typeName";
      if (stream.match(/^\s*[=:]/, false)) return "propertyName";
      return "variableName";
    }

    if (stream.match(/^[{}[\](),=:]/)) {
      return "punctuation";
    }

    stream.next();
    return null;
  },
});

const workspaceHighlightStyle = HighlightStyle.define([
  { tag: tags.keyword, color: "var(--syn-kw)", fontWeight: "700" },
  { tag: tags.typeName, color: "var(--syn-op)", fontWeight: "600" },
  { tag: tags.propertyName, color: "var(--syn-fn)", fontWeight: "600" },
  { tag: tags.string, color: "var(--syn-str)" },
  { tag: tags.number, color: "var(--syn-num)", fontWeight: "600" },
  { tag: tags.comment, color: "var(--syn-com)", fontStyle: "italic" },
  { tag: tags.punctuation, color: "var(--ink-3)" },
]);

const workspaceTheme = EditorView.theme({
  "&": {
    height: "92px",
    fontSize: "12.5px",
    fontFamily: "var(--font-mono)",
    backgroundColor: "var(--surface)",
    color: "var(--ink)",
  },
  ".cm-scroller": {
    overflow: "auto",
    fontFamily: "var(--font-mono)",
    lineHeight: "1.55",
  },
  ".cm-content": {
    padding: "6px 4px",
    caretColor: "var(--accent)",
    fontFamily: "var(--font-mono)",
  },
  ".cm-line": {
    padding: "0 8px",
    fontFamily: "var(--font-mono)",
  },
  ".cm-gutters": {
    backgroundColor: "var(--surface-subtle)",
    color: "var(--ink-muted)",
    borderRight: "1px solid var(--border-faint)",
    fontFamily: "var(--font-mono)",
    fontSize: "11px",
  },
  ".cm-lineNumbers .cm-gutterElement": {
    padding: "0 6px 0 8px",
    minWidth: "24px",
  },
  ".cm-activeLine": {
    backgroundColor: "var(--surface-hover)",
  },
  ".cm-cursor": {
    borderLeftColor: "var(--accent)",
    borderLeftWidth: "1.5px",
  },
  ".cm-placeholder": {
    color: "var(--ink-muted)",
    fontFamily: "var(--font-mono)",
  },
  "&.cm-focused": {
    outline: "none",
  },
});

export function WorkspaceEditor({
  id = "workspace-input",
  value,
  onChange,
  onCheck,
  placeholderText = '[catalogs.lake]\ntype = "iceberg"\nuri = "s3://bucket/warehouse"',
  height,
  readOnly = false,
}: {
  id?: string;
  value: string;
  onChange: (next: string) => void;
  onCheck?: () => void;
  placeholderText?: string;
  height?: string;
  readOnly?: boolean;
}) {
  const hostRef = useRef<HTMLDivElement>(null);
  const viewRef = useRef<EditorView | null>(null);
  const readOnlyCompRef = useRef(new Compartment());
  const onChangeRef = useRef(onChange);
  const onCheckRef = useRef(onCheck);

  onChangeRef.current = onChange;
  onCheckRef.current = onCheck;

  useEffect(() => {
    const host = hostRef.current;
    if (!host) return;

    const sizeTheme = height
      ? EditorView.theme({ "&": { height } })
      : [];

    const state = EditorState.create({
      doc: value,
      extensions: [
        lineNumbers(),
        highlightActiveLine(),
        history(),
        bracketMatching(),
        goosefileLanguage,
        syntaxHighlighting(workspaceHighlightStyle),
        placeholder(placeholderText),
        workspaceTheme,
        sizeTheme,
        readOnlyCompRef.current.of([
          EditorState.readOnly.of(readOnly),
          EditorView.editable.of(!readOnly),
        ]),
        EditorView.contentAttributes.of({ "aria-label": "Goosefile Workspace" }),
        keymap.of([
          {
            key: "Mod-Enter",
            run: () => {
              onCheckRef.current?.();
              return true;
            },
          },
          indentWithTab,
          ...defaultKeymap,
          ...historyKeymap,
        ]),
        EditorView.updateListener.of((update) => {
          if (update.docChanged) {
            onChangeRef.current(update.state.doc.toString());
          }
        }),
      ],
    });

    const view = new EditorView({ state, parent: host });
    viewRef.current = view;
    return () => {
      view.destroy();
      viewRef.current = null;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    const view = viewRef.current;
    if (!view) return;
    view.dispatch({
      effects: readOnlyCompRef.current.reconfigure([
        EditorState.readOnly.of(readOnly),
        EditorView.editable.of(!readOnly),
      ]),
    });
  }, [readOnly]);

  useEffect(() => {
    const view = viewRef.current;
    if (!view) return;
    const current = view.state.doc.toString();
    if (current !== value) {
      view.dispatch({
        changes: { from: 0, to: current.length, insert: value },
      });
    }
  }, [value]);

  return <div id={id} ref={hostRef} className="workspace-editor" data-workspace-editor="true" />;
}
