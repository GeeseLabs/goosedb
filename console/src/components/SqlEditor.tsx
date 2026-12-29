import { completionTables, quotedCompletionRange } from "../lib/sql";
import { quoteIdent, quoteSingleIdent } from "../lib/format";
import { autocompletion, closeCompletion, type Completion, type CompletionContext } from "@codemirror/autocomplete";
import { defaultKeymap, history, historyKeymap, indentWithTab } from "@codemirror/commands";
import { catalogHasRootSchema, isLocalMemoryRelation, quoteRelation, relationPartsForSystemEntry } from "../lib/tableSummary";
import { PostgreSQL, schemaCompletionSource, sql } from "@codemirror/lang-sql";
import { bracketMatching, HighlightStyle, syntaxHighlighting } from "@codemirror/language";
import { Compartment, EditorState } from "@codemirror/state";
import {
  EditorView,
  Decoration,
  WidgetType,
  highlightActiveLine,
  highlightActiveLineGutter,
  keymap,
  lineNumbers,
  placeholder,
} from "@codemirror/view";
import { tags } from "@lezer/highlight";
import { forwardRef, useEffect, useImperativeHandle, useRef } from "react";
import type { CatalogView } from "../types";

import type { EditorIssue } from "../lib/editorIssue";

class IssueWidget extends WidgetType {
  constructor(
    readonly summary: string,
    readonly message: string,
  ) {
    super();
  }
  eq(other: IssueWidget) {
    return this.summary === other.summary && this.message === other.message;
  }
  toDOM() {
    const details = document.createElement("details");
    details.className = "query-error";
    const summary = document.createElement("summary");
    const msg = document.createElement("span");
    msg.className = "query-error-msg";
    msg.textContent = this.summary;
    const toggle = document.createElement("span");
    toggle.className = "query-error-toggle";
    toggle.textContent = "Details";
    summary.append(msg, toggle);
    const full = document.createElement("pre");
    full.textContent = this.message;
    details.append(summary, full);
    return details;
  }
  ignoreEvent() {
    return true;
  }
}

export interface SqlEditorHandle {
  insertAtCursor: (text: string) => void;
  getSelection: () => { from: number; to: number };
  focus: () => void;
  jumpToLine: (lineNumber: number) => void;
}

interface SqlEditorProps {
  id?: string;
  autoFocus?: boolean;
  issue: EditorIssue | null;
  value: string;
  onChange: (next: string) => void;
  onRun: (forceAll?: boolean) => void;
  onSelectionChange?: (sel: { from: number; to: number }) => void;
  catalog: CatalogView | null;
}

const gooseHighlightStyle = HighlightStyle.define([
  { tag: [tags.keyword, tags.operatorKeyword, tags.controlKeyword], color: "var(--syn-kw)", fontWeight: "700" },
  { tag: [tags.function(tags.variableName), tags.standard(tags.name)], color: "var(--syn-fn)", fontWeight: "600" },
  { tag: [tags.string, tags.special(tags.string)], color: "var(--syn-str)" },
  { tag: [tags.number, tags.integer, tags.float, tags.bool], color: "var(--syn-num)", fontWeight: "600" },
  { tag: [tags.comment, tags.lineComment, tags.blockComment], color: "var(--syn-com)", fontStyle: "italic" },
  { tag: [tags.typeName], color: "var(--syn-op)", fontWeight: "600" },
]);

function buildSqlSchema(catalog: CatalogView | null): Record<string, string[]> {
  const schema: Record<string, string[]> = {};
  if (!catalog) return schema;
  for (const t of catalog.tables) {
    const cols = t.schema_fields.map((f) => f.name);
    schema[t.name] = cols;
    if (t.table_name && t.table_name !== t.name && !schema[t.table_name]) {
      schema[t.table_name] = cols;
    }
  }
  return schema;
}

function applyQuotedCompletion(rendered: string) {
  return (view: EditorView, _completion: Completion, from: number, to: number) => {
    const range = quotedCompletionRange(view.state.doc.toString(), from, to);
    view.dispatch({
      changes: { from: range.from, to: range.to, insert: rendered },
      selection: { anchor: range.from + rendered.length },
    });
  };
}

function normalizeCompletionLabel(label: string, rawNames: Set<string>): string {
  if (rawNames.has(label)) return label;
  if (label.length >= 2 && label.startsWith('"') && label.endsWith('"')) {
    return label.slice(1, -1).replaceAll('""', '"');
  }
  return label;
}

function buildSqlExtensions(catalog: CatalogView | null) {
  const seenTables = new Set<string>();
  const rawSchemaNames = new Set<string>();
  const tableOptions: Completion[] = [];
  const catTypeByName = new Map((catalog?.catalogs ?? []).map((c) => [c.catalog_name, c.catalog_type]));
  for (const t of catalog?.tables ?? []) {
    rawSchemaNames.add(t.name);
    if (t.table_name) rawSchemaNames.add(t.table_name);
    for (const part of t.name.split(".")) rawSchemaNames.add(part);
    for (const f of t.schema_fields) rawSchemaNames.add(f.name);
    const shortName = t.table_name || (t.name.split(".").pop() ?? t.name);
    const catType = catTypeByName.get(t.catalog_name) ?? "custom";
    const meta = { tableType: t.table_type, format: t.format || t.kind };
    const isMemoryDefault = isLocalMemoryRelation(t.catalog_name, catType, t.schema_name, meta);
    const label = isMemoryDefault ? shortName : t.name;
    const key = label.toLowerCase();
    if (seenTables.has(key)) continue;
    seenTables.add(key);
    const parts = isMemoryDefault
      ? [shortName]
      : relationPartsForSystemEntry(
          t.catalog_name,
          catType,
          t.schema_name,
          t.table_name,
          catalogHasRootSchema(catalog, t.catalog_name),
          meta,
        );
    const isSample = t.kind === "sample" || t.catalog_name.toLowerCase() === "sample";
    tableOptions.push({
      label,
      apply: applyQuotedCompletion(quoteRelation(label, parts)),
      detail: (t.format || t.kind).toLowerCase(),
      type: "class",
      boost: isSample ? 70 : 95,
    });
  }

  const schemaSource = schemaCompletionSource({ dialect: PostgreSQL, schema: buildSqlSchema(catalog) });
  const catalogSource = PostgreSQL.language.data.of({
    autocomplete: (context: CompletionContext) => {
      if (!catalog || catalog.tables.length === 0) return null;
      const word = context.matchBefore(/[\w$]+/);

      const docText = context.state.doc.toString();
      const beforeWord = docText.slice(0, word?.from ?? context.pos);
      const beforeToken = beforeWord.endsWith('"') ? beforeWord.slice(0, -1) : beforeWord;
      const qualifierMatch = beforeToken.match(/(?:"((?:""|[^"\n])+)"|([\w$]+))\.$/);
      const qualifier = qualifierMatch?.[1]?.replaceAll('""', '"') ?? qualifierMatch?.[2];
      if (!word && !qualifier && !beforeWord.endsWith('"') && !context.explicit) return null;
      const afterTableKw = /\b(?:from|join)\s+$/i.test(beforeToken);

      if (afterTableKw) {
        return tableOptions.length
          ? { from: word?.from ?? context.pos, options: tableOptions, validFor: /^[\w$]*$/ }
          : null;
      }

      const referenced = completionTables(docText, context.pos, qualifier);
      const matchedTables = catalog.tables.filter((t) => {
        const nameLower = t.name.toLowerCase();
        const shortLower = (t.table_name || (t.name.split(".").pop() ?? t.name)).toLowerCase();
        const schemaQualLower = t.schema_name ? `${t.schema_name}.${t.table_name}`.toLowerCase() : shortLower;
        return referenced.has(nameLower) || referenced.has(shortLower) || referenced.has(schemaQualLower);
      });

      const options: Completion[] = [];
      const seen = new Set<string>();

      if (matchedTables.length > 0) {
        for (const t of matchedTables) {
          for (const f of t.schema_fields) {
            const source = t.name;
            const key = `${source}|${f.name}`.toLowerCase();
            if (seen.has(key)) continue;
            seen.add(key);
            options.push({
              label: f.name,
              apply: applyQuotedCompletion(quoteSingleIdent(f.name)),
              detail: `${f.data_type.toLowerCase()} · ${source}`,
              type: "property",
              boost: 95,
            });
          }
        }
      } else if (!qualifier) {
        for (const t of catalog.tables) {
          const shortTable = t.table_name || (t.name.split(".").pop() ?? t.name);
          const isSample = t.kind === "sample" || t.catalog_name.toLowerCase() === "sample";
          for (const f of t.schema_fields) {
            const key = `${f.name.toLowerCase()}|${shortTable.toLowerCase()}`;
            if (seen.has(key)) continue;
            seen.add(key);
            options.push({
              label: f.name,
              apply: applyQuotedCompletion(quoteSingleIdent(f.name)),
              detail: `${shortTable} · ${f.data_type.toLowerCase()}`,
              type: "property",
              boost: isSample ? 20 : 65,
            });
          }
        }
      }

      return options.length ? { from: word?.from ?? context.pos, options, validFor: /^[\w$]*$/ } : null;
    },
  });

  return [
    catalogSource,
    // Prefer the catalog entry with storage details and apply consistent SQL identifier quoting.
    PostgreSQL.language.data.of({
      autocomplete: async (context: CompletionContext) => {
        const result = await schemaSource(context);
        if (!result) return null;
        const afterTable = /\b(?:from|join)\s+"?$/i.test(context.state.sliceDoc(0, result.from));
        const options = result.options
          .filter((option) => !(afterTable && seenTables.has(option.label.toLowerCase())))
          .map((option) => {
            const raw = normalizeCompletionLabel(option.label, rawSchemaNames);
            return {
              ...option,
              apply: applyQuotedCompletion(
                option.type === "type" || option.type === "class"
                  ? quoteIdent(raw)
                  : quoteSingleIdent(raw),
              ),
            };
          });
        return options.length ? { ...result, options } : null;
      },
    }),
    sql({ dialect: PostgreSQL, upperCaseKeywords: true }),
  ];
}

export const SqlEditor = forwardRef<SqlEditorHandle, SqlEditorProps>(function SqlEditor(
  { id = "sql-input", autoFocus = true, value, onChange, onRun, onSelectionChange, catalog, issue },
  ref,
) {
  const hostRef = useRef<HTMLDivElement | null>(null);
  const viewRef = useRef<EditorView | null>(null);
  const annotations = useRef(new Compartment());
  const sqlCompartmentRef = useRef(new Compartment());
  const onChangeRef = useRef(onChange);
  const onRunRef = useRef(onRun);
  const onSelectionChangeRef = useRef(onSelectionChange);

  onChangeRef.current = onChange;
  onRunRef.current = onRun;
  onSelectionChangeRef.current = onSelectionChange;

  useImperativeHandle(
    ref,
    () => ({
      insertAtCursor(text: string) {
        const view = viewRef.current;
        if (!view) return;
        const { from, to } = view.state.selection.main;
        view.dispatch({
          changes: { from, to, insert: text },
          selection: { anchor: from + text.length },
        });
        view.focus();
      },
      getSelection() {
        const view = viewRef.current;
        if (!view) return { from: 0, to: 0 };
        const { from, to } = view.state.selection.main;
        return { from, to };
      },
      focus() {
        viewRef.current?.focus();
      },
      jumpToLine(lineNumber: number) {
        const view = viewRef.current;
        if (!view) return;
        const clamped = Math.max(1, Math.min(lineNumber, view.state.doc.lines));
        const line = view.state.doc.line(clamped);
        view.dispatch({
          selection: { anchor: line.from },
          effects: EditorView.scrollIntoView(line.from, { y: "center" }),
        });
        view.focus();
      },
    }),
    [],
  );

  useEffect(() => {
    if (!hostRef.current) return;
    const runBinding = keymap.of([
      {
        key: "Mod-Enter",
        run: () => {
          if (viewRef.current) closeCompletion(viewRef.current);
          onRunRef.current(false);
          return true;
        },
      },
      {
        key: "Mod-Shift-Enter",
        run: () => {
          if (viewRef.current) closeCompletion(viewRef.current);
          onRunRef.current(true);
          return true;
        },
      },
    ]);

    const state = EditorState.create({
      doc: value,
      extensions: [
        annotations.current.of([]),
        lineNumbers(),
        highlightActiveLineGutter(),
        highlightActiveLine(),
        history(),
        bracketMatching(),
        autocompletion({ activateOnTyping: true }),
        syntaxHighlighting(gooseHighlightStyle),
        sqlCompartmentRef.current.of(buildSqlExtensions(catalog)),
        runBinding,
        keymap.of([...defaultKeymap, ...historyKeymap, indentWithTab]),
        placeholder("Write SQL... (Cmd/Ctrl+Enter runs selection or statement; Shift+Cmd/Ctrl+Enter runs all)"),
        EditorView.updateListener.of((update) => {
          if (update.docChanged) {
            onChangeRef.current(update.state.doc.toString());
          }
          if (update.selectionSet || update.docChanged) {
            const { from, to } = update.state.selection.main;
            onSelectionChangeRef.current?.({ from, to });
          }
        }),
        EditorView.theme({
          "&": { height: "100%" },
          ".cm-scroller": { overflow: "auto", lineHeight: "1.65" },
          ".cm-content": { padding: "12px 0" },
          ".cm-line": { padding: "0 14px" },
        }),
      ],
    });

    const view = new EditorView({ state, parent: hostRef.current });
    viewRef.current = view;
    if (autoFocus) view.focus();
    onSelectionChangeRef.current?.({ from: 0, to: 0 });
    return () => {
      view.destroy();
      viewRef.current = null;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Keep external programmatic SQL changes in sync without clobbering user typing.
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

  useEffect(() => {
    const view = viewRef.current;
    if (!view) return;
    const marks = [];
    if (issue && issue.from !== null && issue.to !== null && view.state.doc.toString() === issue.document) {
      if (issue.from < issue.to) {
        marks.push(Decoration.mark({ class: "sql-error-span" }).range(issue.from, issue.to));
      }
      if (issue.relatedFrom !== null && issue.relatedTo !== null && issue.relatedFrom < issue.relatedTo) {
        marks.push(Decoration.mark({ class: "sql-error-related" }).range(issue.relatedFrom, issue.relatedTo));
      }
      const end = view.state.doc.lineAt(issue.from).to;
      marks.push(
        Decoration.widget({ widget: new IssueWidget(issue.summary, issue.message), block: true, side: 1 }).range(end),
      );
    }
    view.dispatch({
      effects: annotations.current.reconfigure(EditorView.decorations.of(Decoration.set(marks, true))),
    });
    if (issue?.from != null && marks.length) {
      view.dispatch({ effects: EditorView.scrollIntoView(issue.from) });
    }
  }, [issue]);

  // Refresh autocomplete schema whenever catalog updates.
  useEffect(() => {
    const view = viewRef.current;
    if (!view) return;
    view.dispatch({
      effects: sqlCompartmentRef.current.reconfigure(buildSqlExtensions(catalog)),
    });
  }, [catalog]);

  return <div ref={hostRef} id={id} className="h-full w-full overflow-hidden" />;
});
