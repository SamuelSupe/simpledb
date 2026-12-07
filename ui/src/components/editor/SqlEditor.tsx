import { forwardRef, useCallback, useEffect, useImperativeHandle, useMemo, useRef } from 'react';
import { Compartment, EditorState, Prec, RangeSetBuilder } from '@codemirror/state';
import {
  Decoration,
  type DecorationSet,
  drawSelection,
  EditorView,
  highlightActiveLine,
  highlightActiveLineGutter,
  keymap,
  lineNumbers,
  placeholder as cmPlaceholder,
  ViewPlugin,
  type ViewUpdate,
} from '@codemirror/view';
import { defaultKeymap, history, historyKeymap, indentWithTab } from '@codemirror/commands';
import {
  autocompletion,
  closeBrackets,
  closeBracketsKeymap,
  completionKeymap,
  type Completion,
  type CompletionContext,
} from '@codemirror/autocomplete';
import {
  bracketMatching,
  HighlightStyle,
  syntaxHighlighting,
} from '@codemirror/language';
import { MySQL, sql } from '@codemirror/lang-sql';
import { highlightSelectionMatches, searchKeymap } from '@codemirror/search';
import { tags } from '@lezer/highlight';
import type { SchemaResponse } from '../../api/types';
import type { Theme } from '../../state/useTheme';
import { getStatementAtCursor, splitSqlStatements } from '../../utils/sqlParser';
import { SIMPLEDB_FUNCTIONS } from '../../utils/templates';

export interface EditorCursorInfo {
  cursor: number;
  line: number;
  col: number;
  hasSelection: boolean;
  selectionLength: number;
  stmtIndex: number;
  stmtCount: number;
}

export interface SqlEditorHandle {
  insertText: (text: string) => void;
  getSelectionOrCursor: () => { selection: string; cursor: number };
  focus: () => void;
}

interface SqlEditorProps {
  tabId: string;
  value: string;
  schema: SchemaResponse | null;
  theme: Theme;
  placeholder?: string;
  onChange: (value: string) => void;
  onCursorChange?: (info: EditorCursorInfo) => void;
  onRunActive: () => void;
  onRunAll: () => void;
  onExplain: () => void;
  onFormat: () => void;
}

const darkHighlight = HighlightStyle.define([
  { tag: tags.keyword, color: '#7dd3fc', fontWeight: '600' },
  { tag: tags.operatorKeyword, color: '#7dd3fc', fontWeight: '600' },
  { tag: tags.typeName, color: '#c4b5fd' },
  { tag: tags.string, color: '#86efac' },
  { tag: tags.number, color: '#fcd34d' },
  { tag: tags.bool, color: '#fca5a5' },
  { tag: tags.null, color: '#94a3b8', fontStyle: 'italic' },
  { tag: tags.comment, color: '#64748b', fontStyle: 'italic' },
  { tag: tags.operator, color: '#cbd5e1' },
  { tag: tags.punctuation, color: '#94a3b8' },
  { tag: tags.name, color: '#e2e8f0' },
  { tag: tags.propertyName, color: '#93c5fd' },
]);

const lightHighlight = HighlightStyle.define([
  { tag: tags.keyword, color: '#0369a1', fontWeight: '600' },
  { tag: tags.operatorKeyword, color: '#0369a1', fontWeight: '600' },
  { tag: tags.typeName, color: '#6d28d9' },
  { tag: tags.string, color: '#15803d' },
  { tag: tags.number, color: '#b45309' },
  { tag: tags.bool, color: '#be123c' },
  { tag: tags.null, color: '#64748b', fontStyle: 'italic' },
  { tag: tags.comment, color: '#94a3b8', fontStyle: 'italic' },
  { tag: tags.operator, color: '#334155' },
  { tag: tags.punctuation, color: '#64748b' },
  { tag: tags.name, color: '#0f172a' },
  { tag: tags.propertyName, color: '#1d4ed8' },
]);

const SIMPLEDB_EXTRA_KEYWORDS: Completion[] = [
  { label: 'USING INVERTED', type: 'keyword', detail: 'SimpleDB JSON index' },
  { label: 'EXPLAIN FORMAT=JSON', type: 'keyword', detail: 'Visual query plan' },
  { label: 'MEMBER OF', type: 'keyword', detail: 'JSON array membership' },
  { label: 'SAVEPOINT', type: 'keyword', detail: 'Nested transaction point' },
  { label: 'ROLLBACK TO SAVEPOINT', type: 'keyword', detail: 'Partial rollback' },
  { label: 'RELEASE SAVEPOINT', type: 'keyword', detail: 'Drop savepoint' },
  { label: 'WITH RECURSIVE', type: 'keyword', detail: 'Recursive CTE' },
  { label: 'GENERATED ALWAYS AS', type: 'keyword', detail: 'Generated column' },
  { label: 'AUTO_INCREMENT', type: 'keyword', detail: 'Sequence key' },
  { label: 'COLLATE utf8mb4_general_ci', type: 'keyword', detail: 'Case-insensitive' },
];

const activeStmtLineDeco = Decoration.line({ class: 'cm-active-stmt-line' });

function computeActiveStatementDecorations(view: EditorView): DecorationSet {
  const docStr = view.state.doc.toString();
  const stmts = splitSqlStatements(docStr);
  if (stmts.length <= 1) return Decoration.none;

  const head = view.state.selection.main.head;
  const active = getStatementAtCursor(docStr, head);
  if (!active) return Decoration.none;

  const startLine = view.state.doc.lineAt(Math.min(active.start, view.state.doc.length)).number;
  const endLine = view.state.doc.lineAt(Math.min(active.end, view.state.doc.length)).number;
  const builder = new RangeSetBuilder<Decoration>();
  for (let ln = startLine; ln <= endLine; ln++) {
    const line = view.state.doc.line(ln);
    builder.add(line.from, line.from, activeStmtLineDeco);
  }
  return builder.finish();
}

const activeStatementPlugin = ViewPlugin.fromClass(
  class {
    decorations: DecorationSet;
    constructor(view: EditorView) {
      this.decorations = computeActiveStatementDecorations(view);
    }
    update(update: ViewUpdate) {
      if (update.docChanged || update.selectionSet) {
        this.decorations = computeActiveStatementDecorations(update.view);
      }
    }
  },
  { decorations: (v) => v.decorations },
);

function extractReferencedTables(sqlText: string): Set<string> {
  const refs = new Set<string>();
  const re = /\b(?:FROM|JOIN|UPDATE|INTO)\s+`?([A-Za-z_][A-Za-z0-9_]*)`?/gi;
  let m: RegExpExecArray | null;
  while ((m = re.exec(sqlText)) !== null) {
    refs.add(m[1].toLowerCase());
  }
  return refs;
}

function buildCursorInfo(state: EditorState): EditorCursorInfo {
  const main = state.selection.main;
  const lineObj = state.doc.lineAt(main.head);
  const docStr = state.doc.toString();
  const stmts = splitSqlStatements(docStr);
  const active = getStatementAtCursor(docStr, main.head);
  const stmtIndex = active ? stmts.findIndex((s) => s.start === active.start && s.end === active.end) + 1 : 0;
  return {
    cursor: main.head,
    line: lineObj.number,
    col: main.head - lineObj.from + 1,
    hasSelection: main.from !== main.to,
    selectionLength: Math.abs(main.to - main.from),
    stmtIndex,
    stmtCount: stmts.length,
  };
}

export const SqlEditor = forwardRef<SqlEditorHandle, SqlEditorProps>(
  (
    {
      tabId,
      value,
      schema,
      theme,
      placeholder = '-- Write SQL here (Cmd/Ctrl + Enter to run)...',
      onChange,
      onCursorChange,
      onRunActive,
      onRunAll,
      onExplain,
      onFormat,
    },
    ref,
  ) => {
    const hostRef = useRef<HTMLDivElement>(null);
    const viewRef = useRef<EditorView | null>(null);
    const stateCacheRef = useRef<Map<string, { state: EditorState; scrollTop: number }>>(new Map());
    const activeTabIdRef = useRef(tabId);
    const schemaRef = useRef(schema);
    schemaRef.current = schema;
    const themeRef = useRef(theme);
    themeRef.current = theme;

    const sqlCompartment = useMemo(() => new Compartment(), []);
    const themeCompartment = useMemo(() => new Compartment(), []);
    const completionCompartment = useMemo(() => new Compartment(), []);

    const callbacksRef = useRef({
      onChange,
      onCursorChange,
      onRunActive,
      onRunAll,
      onExplain,
      onFormat,
    });
    callbacksRef.current = {
      onChange,
      onCursorChange,
      onRunActive,
      onRunAll,
      onExplain,
      onFormat,
    };

    const buildSqlExtension = useCallback((sc: SchemaResponse | null) => {
      const sqlSchema: Record<string, string[]> = {};
      if (sc) {
        for (const tbl of sc.tables) {
          sqlSchema[tbl.name] = tbl.columns.map((c) => c.name);
        }
        for (const vw of sc.views) {
          sqlSchema[vw.name] = vw.columns;
        }
      }
      return sql({
        dialect: MySQL,
        schema: sqlSchema,
        defaultSchema: sc?.current_database,
        upperCaseKeywords: true,
      });
    }, []);

    const buildCompletionExtensions = useCallback((sc: SchemaResponse | null) => {
      const simpleDbSource = (context: CompletionContext) => {
        // Defer dot-qualified completion (e.g. `events.`) to @codemirror/lang-sql
        const beforeDot = context.matchBefore(/\.\w*/);
        if (beforeDot) return null;

        const word = context.matchBefore(/[A-Za-z_][A-Za-z0-9_$]*/);
        if (!word || (word.from === word.to && !context.explicit)) return null;

        const docText = context.state.doc.toString();
        const activeStmt = getStatementAtCursor(docText, context.pos)?.text ?? docText;
        const referenced = extractReferencedTables(activeStmt);

        const options: Completion[] = [
          ...SIMPLEDB_EXTRA_KEYWORDS,
          ...SIMPLEDB_FUNCTIONS.map((f) => ({
            label: f.name,
            type: 'function',
            detail: f.detail,
            info: f.info,
            boost: 5,
          })),
        ];

        if (sc) {
          for (const tbl of sc.tables) {
            const isRef = referenced.has(tbl.name.toLowerCase());
            options.push({
              label: tbl.name,
              type: 'class',
              detail: `table (${tbl.columns.length}c)`,
              boost: isRef ? 35 : 28,
            });
            for (const col of tbl.columns) {
              options.push({
                label: col.name,
                type: 'property',
                detail: `${tbl.name} · ${col.data_type}${col.primary_key ? ' [PK]' : ''}`,
                boost: isRef ? 45 : 12,
              });
            }
          }
          for (const vw of sc.views) {
            options.push({
              label: vw.name,
              type: 'interface',
              detail: 'view',
              boost: 24,
            });
          }
        }

        return {
          from: word.from,
          options,
          validFor: /^[A-Za-z0-9_$]*$/,
        };
      };

      return [
        MySQL.language.data.of({ autocomplete: simpleDbSource }),
        autocompletion({ activateOnTyping: true, maxRenderedOptions: 40 }),
      ];
    }, []);

    const createTabState = useCallback(
      (docText: string) => {
        const shortcutKeymap = Prec.highest(
          keymap.of([
            {
              key: 'Mod-Enter',
              run: () => {
                callbacksRef.current.onRunActive();
                return true;
              },
            },
            {
              key: 'Mod-Shift-Enter',
              run: () => {
                callbacksRef.current.onRunAll();
                return true;
              },
            },
            {
              key: 'Mod-e',
              run: () => {
                callbacksRef.current.onExplain();
                return true;
              },
            },
            {
              key: 'Shift-Alt-f',
              run: () => {
                callbacksRef.current.onFormat();
                return true;
              },
            },
          ]),
        );

        return EditorState.create({
          doc: docText,
          extensions: [
            lineNumbers(),
            highlightActiveLineGutter(),
            highlightActiveLine(),
            activeStatementPlugin,
            drawSelection(),
            history(),
            bracketMatching(),
            closeBrackets(),
            highlightSelectionMatches(),
            cmPlaceholder(placeholder),
            sqlCompartment.of(buildSqlExtension(schemaRef.current)),
            completionCompartment.of(buildCompletionExtensions(schemaRef.current)),
            themeCompartment.of(
              syntaxHighlighting(themeRef.current === 'dark' ? darkHighlight : lightHighlight),
            ),
            shortcutKeymap,
            keymap.of([
              ...closeBracketsKeymap,
              ...completionKeymap,
              ...searchKeymap,
              ...historyKeymap,
              ...defaultKeymap,
              indentWithTab,
            ]),
            EditorView.updateListener.of((update) => {
              if (update.docChanged) {
                callbacksRef.current.onChange(update.state.doc.toString());
              }
              if (update.selectionSet || update.docChanged) {
                callbacksRef.current.onCursorChange?.(buildCursorInfo(update.state));
              }
            }),
            EditorView.lineWrapping,
          ],
        });
      },
      [
        buildCompletionExtensions,
        buildSqlExtension,
        completionCompartment,
        placeholder,
        sqlCompartment,
        themeCompartment,
      ],
    );

    useEffect(() => {
      if (!hostRef.current) return;
      const initialState = createTabState(value);
      const view = new EditorView({
        state: initialState,
        parent: hostRef.current,
      });
      viewRef.current = view;
      activeTabIdRef.current = tabId;
      callbacksRef.current.onCursorChange?.(buildCursorInfo(initialState));

      return () => {
        view.destroy();
        viewRef.current = null;
      };
      // eslint-disable-next-line react-hooks/exhaustive-deps
    }, []);

    // Switch per-tab EditorState seamlessly preserving undo/redo, cursor & scroll
    useEffect(() => {
      const view = viewRef.current;
      if (!view) return;
      const prevId = activeTabIdRef.current;
      if (prevId !== tabId) {
        stateCacheRef.current.set(prevId, {
          state: view.state,
          scrollTop: view.scrollDOM.scrollTop,
        });
        // Cap cache size to prevent unbounded memory growth
        if (stateCacheRef.current.size > 32) {
          const oldest = stateCacheRef.current.keys().next().value;
          if (oldest && oldest !== tabId) stateCacheRef.current.delete(oldest);
        }

        const cached = stateCacheRef.current.get(tabId);
        const nextState =
          cached && cached.state.doc.toString() === value
            ? cached.state
            : createTabState(value);

        view.setState(nextState);
        // Ensure latest schema/theme compartments are applied to restored state
        view.dispatch({
          effects: [
            sqlCompartment.reconfigure(buildSqlExtension(schemaRef.current)),
            completionCompartment.reconfigure(buildCompletionExtensions(schemaRef.current)),
            themeCompartment.reconfigure(
              syntaxHighlighting(themeRef.current === 'dark' ? darkHighlight : lightHighlight),
            ),
          ],
        });
        view.scrollDOM.scrollTop = cached?.scrollTop ?? 0;
        activeTabIdRef.current = tabId;
        callbacksRef.current.onCursorChange?.(buildCursorInfo(view.state));
        return;
      }

      // Same tab external update (e.g., Format SQL, Load Sample, Load History)
      const cur = view.state.doc.toString();
      if (cur !== value) {
        view.dispatch({
          changes: { from: 0, to: cur.length, insert: value },
        });
      }
    }, [
      tabId,
      value,
      createTabState,
      buildSqlExtension,
      buildCompletionExtensions,
      sqlCompartment,
      completionCompartment,
      themeCompartment,
    ]);

    // Update SQL schema completion dynamically
    useEffect(() => {
      const view = viewRef.current;
      if (!view) return;
      view.dispatch({
        effects: [
          sqlCompartment.reconfigure(buildSqlExtension(schema)),
          completionCompartment.reconfigure(buildCompletionExtensions(schema)),
        ],
      });
    }, [schema, sqlCompartment, completionCompartment, buildSqlExtension, buildCompletionExtensions]);

    // Update syntax highlight theme dynamically
    useEffect(() => {
      const view = viewRef.current;
      if (!view) return;
      view.dispatch({
        effects: themeCompartment.reconfigure(
          syntaxHighlighting(theme === 'dark' ? darkHighlight : lightHighlight),
        ),
      });
    }, [theme, themeCompartment]);

    useImperativeHandle(ref, () => ({
      insertText(text: string) {
        const view = viewRef.current;
        if (!view) return;
        const { from, to } = view.state.selection.main;
        view.dispatch({
          changes: { from, to, insert: text },
          selection: { anchor: from + text.length },
        });
        view.focus();
      },
      getSelectionOrCursor() {
        const view = viewRef.current;
        if (!view) return { selection: '', cursor: 0 };
        const main = view.state.selection.main;
        const selection = main.from !== main.to ? view.state.sliceDoc(main.from, main.to) : '';
        return { selection, cursor: main.head };
      },
      focus() {
        viewRef.current?.focus();
      },
    }));

    return <div ref={hostRef} className="h-full w-full overflow-hidden" />;
  },
);

SqlEditor.displayName = 'SqlEditor';
