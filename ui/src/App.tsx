import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Clock, X } from 'lucide-react';
import {
  executeQuery,
  executeQueryBatch,
  executeTxBatch,
  SimpleDbApiError,
  streamQuery,
} from './api/client';
import type { Lsn, ExecutionErrorState, ExecutionResultItem } from './api/types';
import { ConnectionModal } from './components/ConnectionModal';
import { EditorTabs } from './components/editor/EditorTabs';
import { EditorToolbar } from './components/editor/EditorToolbar';
import { ParamsDrawer } from './components/editor/ParamsDrawer';
import { SqlEditor, type EditorCursorInfo, type SqlEditorHandle } from './components/editor/SqlEditor';
import { TxBar } from './components/editor/TxBar';
import { ResultsPane } from './components/results/ResultsPane';
import { modKey, ShortcutsModal } from './components/ShortcutsModal';
import { Sidebar } from './components/sidebar/Sidebar';
import { SplitPane } from './components/SplitPane';
import { StatusBar } from './components/StatusBar';
import { TopBar } from './components/TopBar';
import { useI18n } from './i18n';
import { useConnection } from './state/useConnection';
import { useTheme } from './state/useTheme';
import { useTransaction } from './state/useTransaction';
import { useWorkbench } from './state/useWorkbench';
import { formatSql } from './utils/sqlFormat';
import {
  countPlaceholders,
  detectControlCommand,
  getStatementAtCursor,
  isDdlStatement,
  isExplainStatement,
  isWriteOrDdl,
  serializeParamItem,
  splitSqlStatements,
} from './utils/sqlParser';
import { SAMPLE_QUICKSTART_SQL } from './utils/templates';

interface TabExecutionState {
  results: ExecutionResultItem[];
  activeResultIdx: number;
  error: ExecutionErrorState | null;
  statusMessage: string | null;
  cancelled?: boolean;
}

const narrowViewport = window.matchMedia('(max-width: 760px)');

const EMPTY_TAB_RESULT: TabExecutionState = {
  results: [],
  activeResultIdx: 0,
  error: null,
  statusMessage: null,
};

function makeResultId(): string {
  return `res_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 6)}`;
}

export const App: React.FC = () => {
  const { t } = useI18n();
  const { theme, toggleTheme } = useTheme();
  const workbench = useWorkbench();
  const editorRef = useRef<SqlEditorHandle>(null);

  const [narrow, setNarrow] = useState(narrowViewport.matches);
  const [sidebarExpanded, setSidebarExpanded] = useState(true);
  const [drawerOpen, setDrawerOpen] = useState(false);
  const sidebarOpen = narrow ? drawerOpen : sidebarExpanded;
  const dismissNarrowSidebar = () => setDrawerOpen(false);
  useEffect(() => {
    const updateLayout = () => {
      setNarrow(narrowViewport.matches);
      setDrawerOpen(false);
    };
    narrowViewport.addEventListener('change', updateLayout);
    return () => narrowViewport.removeEventListener('change', updateLayout);
  }, []);

  const [connModalOpen, setConnModalOpen] = useState(false);
  const [shortcutsOpen, setShortcutsOpen] = useState(false);
  const [paramsOpen, setParamsOpen] = useState(false);
  const [cursorInfo, setCursorInfo] = useState<EditorCursorInfo>({
    cursor: 0,
    line: 1,
    col: 1,
    hasSelection: false,
    selectionLength: 0,
    stmtIndex: 0,
    stmtCount: 0,
  });

  const [runningTabId, setRunningTabId] = useState<string | null>(null);
  const running = runningTabId !== null;
  const [runningElapsedMs, setRunningElapsedMs] = useState(0);
  const [tabStates, setTabStates] = useState<Record<string, TabExecutionState>>({});
  const abortRef = useRef<AbortController | null>(null);

  const currentTabId = workbench.activeTab.id;
  const currentTabState = tabStates[currentTabId] ?? EMPTY_TAB_RESULT;

  const setTabState = useCallback((tabId: string, updater: (prev: TabExecutionState) => TabExecutionState) => {
    setTabStates((prev) => ({
      ...prev,
      [tabId]: updater(prev[tabId] ?? EMPTY_TAB_RESULT),
    }));
  }, []);

  // Live elapsed timer while executing
  useEffect(() => {
    if (!running) {
      setRunningElapsedMs(0);
      return;
    }
    const t0 = performance.now();
    const timer = window.setInterval(() => {
      setRunningElapsedMs(performance.now() - t0);
    }, 100);
    return () => window.clearInterval(timer);
  }, [running]);

  const [activeTxIdForSchema, setActiveTxIdForSchema] = useState<{ id: string; session: string }>();
  const conn = useConnection(activeTxIdForSchema);

  const txApi = useTransaction(
    conn.activeProfile,
    conn.sessionId,
    (lsn) => conn.observeWriteLsn(lsn),
    () => {
      void conn.refreshSchema({ txIdOverride: null });
    },
    id => setActiveTxIdForSchema(id ? { id, session: conn.sessionId } : undefined),
  );

  // Deduplicated recent LSNs from query history for Time Travel quick-pick chips
  const recentLsns = useMemo(() => {
    const seen = new Set<Lsn>();
    const list: { lsn: Lsn; time: string }[] = [];
    for (const h of workbench.history) {
      if (h.sessionId === conn.sessionId && h.ok && h.lsn !== undefined && BigInt(h.lsn) > 0n && !seen.has(h.lsn)) {
        seen.add(h.lsn);
        list.push({
          lsn: h.lsn,
          time: new Date(h.timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }),
        });
        if (list.length >= 6) break;
      }
    }
    return list;
  }, [workbench.history, conn.sessionId]);

  const activeStatementText = useMemo(() => {
    const stmt = getStatementAtCursor(workbench.activeTab.sql, cursorInfo.cursor);
    return stmt?.text ?? workbench.activeTab.sql.trim();
  }, [workbench.activeTab.sql, cursorInfo.cursor]);

  const placeholderCount = useMemo(
    () => countPlaceholders(activeStatementText),
    [activeStatementText],
  );

  const resolveParamsForSql = useCallback(
    (sqlText: string): unknown[] => {
      const needed = countPlaceholders(sqlText);
      if (needed === 0) return [];
      const tab = workbench.activeTab;
      if (tab.rawParamsMode) {
        const parsed = JSON.parse(tab.rawParamsJson || '[]');
        if (!Array.isArray(parsed)) {
          throw new Error('Raw parameters must be a JSON array');
        }
        return parsed;
      }
      const out: unknown[] = [];
      for (let i = 0; i < needed; i++) {
        const item = tab.params[i] ?? { type: 'null', value: '' };
        out.push(serializeParamItem(item));
      }
      return out;
    },
    [workbench.activeTab],
  );

  const handleApiError = useCallback(
    (tabId: string, sqlText: string, err: unknown, startMs: number) => {
      const clientMs = performance.now() - startMs;
      if (err instanceof DOMException && err.name === 'AbortError') {
        setTabState(tabId, () => ({ ...EMPTY_TAB_RESULT, cancelled: true }));
        return;
      }
      if (err instanceof SimpleDbApiError) {
        if (txApi.tx && (err.status === 404 || err.message.toLowerCase().includes('transaction not found'))) {
          txApi.clearExpiredTx();
        }
        setTabState(tabId, (prev) => ({
          ...prev,
          error: {
            sql: sqlText,
            status: err.status,
            code: err.code,
            sqlState: err.sqlState,
            message: err.message,
            retryable: err.retryable,
            traceId: err.traceId,
            clientMs,
          },
        }));
        workbench.pushHistory({
          sessionId: conn.sessionId,
          sql: sqlText,
          database: conn.activeProfile.database,
          tenant: conn.activeProfile.tenant,
          ok: false,
          executionMs: clientMs,
          rowsCount: 0,
          rowsAffected: 0,
          errorMessage: err.message,
        });
      } else {
        const msg = err instanceof Error ? err.message : String(err);
        setTabState(tabId, (prev) => ({
          ...prev,
          error: { sql: sqlText, status: 0, message: msg, clientMs },
        }));
        workbench.pushHistory({
          sessionId: conn.sessionId,
          sql: sqlText,
          database: conn.activeProfile.database,
          tenant: conn.activeProfile.tenant,
          ok: false,
          executionMs: clientMs,
          rowsCount: 0,
          rowsAffected: 0,
          errorMessage: msg,
        });
      }
    },
    [conn.activeProfile.database, conn.activeProfile.tenant, setTabState, txApi, workbench],
  );

  const executeSingleStatement = useCallback(
    async (
      rawSql: string,
      opts?: { stream?: boolean; explain?: boolean; ignoreParams?: boolean; targetTabId?: string },
    ) => {
      const sqlText = rawSql.trim();
      if (!sqlText || abortRef.current) return;
      const tabId = opts?.targetTabId ?? currentTabId;

      const start = performance.now();

      // Intercept interactive transaction control statements typed manually
      const ctrl = detectControlCommand(sqlText);
      if (ctrl && !opts?.explain && !opts?.stream) {
        if (ctrl.kind === 'begin') {
          if (conn.asOfLsn !== undefined) {
            setTabState(tabId, (prev) => ({
              ...prev,
              error: { sql: sqlText, status: 400, message: t('txReadOnlyBlocked'), clientMs: 0 },
            }));
            return;
          }
          try {
            const started = await txApi.begin({ readOnly: ctrl.readOnly });
            setTabState(tabId, () => ({
              results: [],
              activeResultIdx: 0,
              error: null,
              statusMessage: `${t('txStarted')} (${started.txId.split('.').pop()?.slice(0, 8)} · read_lsn=${started.readLsn})`,
            }));
          } catch (err) {
            handleApiError(tabId, sqlText, err, start);
          }
          return;
        }
        if (ctrl.kind === 'commit') {
          if (!txApi.tx) {
            setTabState(tabId, (prev) => ({
              ...prev,
              error: { sql: sqlText, status: 400, message: `${t('noTx')} · COMMIT`, clientMs: 0 },
            }));
            return;
          }
          try {
            const committed = await txApi.commit();
            setTabState(tabId, () => ({
              results: [],
              activeResultIdx: 0,
              error: null,
              statusMessage: committed
                ? `${t('txCommitted')} (commit_lsn=${committed.commit_lsn}, ${committed.duration_ms.toFixed(2)}ms)`
                : t('txCommitted'),
            }));
          } catch (err) {
            handleApiError(tabId, sqlText, err, start);
          }
          return;
        }
        if (ctrl.kind === 'rollback') {
          if (!txApi.tx) {
            setTabState(tabId, (prev) => ({
              ...prev,
              error: { sql: sqlText, status: 400, message: `${t('noTx')} · ROLLBACK`, clientMs: 0 },
            }));
            return;
          }
          try {
            await txApi.rollback();
            setTabState(tabId, () => ({
              results: [],
              activeResultIdx: 0,
              error: null,
              statusMessage: t('txRolledBack'),
            }));
          } catch (err) {
            handleApiError(tabId, sqlText, err, start);
          }
          return;
        }
      }

      const finalSql =
        opts?.explain && !isExplainStatement(sqlText)
          ? `EXPLAIN FORMAT=JSON ${sqlText}`
          : sqlText;

      // Auto-open Params drawer if placeholders exist, drawer is closed, and no params have been configured yet
      if (
        !opts?.ignoreParams &&
        !opts?.explain &&
        !paramsOpen &&
        countPlaceholders(finalSql) > 0 &&
        !workbench.activeTab.rawParamsMode &&
        workbench.activeTab.params.every((p) => p.type === 'auto' && p.value === '')
      ) {
        setParamsOpen(true);
        return;
      }

      let boundParams: unknown[] = [];
      if (!opts?.ignoreParams && !opts?.explain) {
        try {
          boundParams = resolveParamsForSql(finalSql);
        } catch (err) {
          handleApiError(tabId, finalSql, err, start);
          return;
        }
      }

      const controller = new AbortController();
      abortRef.current = controller;
      setTabState(tabId, () => EMPTY_TAB_RESULT);
      setRunningTabId(tabId);

      const reqOpts = {
        database: conn.activeProfile.database,
        txId: conn.asOfLsn === undefined ? txApi.tx?.txId : undefined,
        asOfLsn: conn.asOfLsn,
        minLsn: conn.asOfLsn === undefined && BigInt(conn.minLsn) > 0n ? conn.minLsn : undefined,
        signal: controller.signal,
      };

      try {
        if (opts?.stream) {
          const itemId = makeResultId();
          let streamedRows: unknown[][] = [];
          let headerMeta: ExecutionResultItem | null = null;
          await streamQuery(
            conn.activeProfile,
            { sql: finalSql, params: boundParams },
            reqOpts,
            {
              onHeader(hdr, meta) {
                headerMeta = {
                  id: itemId,
                  sql: finalSql,
                  columns: hdr.columns,
                  rows: [],
                  rowsAffected: hdr.rows_affected,
                  lastInsertId: null,
                  lsn: hdr.lsn,
                  nodeRole: hdr.node_role,
                  serverMs: meta.clientMs,
                  clientMs: meta.clientMs,
                  traceId: meta.traceId,
                  routedVia: meta.routedVia,
                  isStreamed: true,
                  isStreaming: true,
                };
                setTabState(tabId, () => ({
                  results: headerMeta ? [headerMeta] : [],
                  activeResultIdx: 0,
                  error: null,
                  statusMessage: null,
                }));
              },
              onRows(chunk) {
                streamedRows = streamedRows.concat(chunk);
                if (headerMeta) {
                  const snapshot = { ...headerMeta, rows: streamedRows };
                  setTabState(tabId, (prev) => ({ ...prev, results: [snapshot] }));
                }
              },
              onDone(doneMeta) {
                if (headerMeta) {
                  const finished: ExecutionResultItem = {
                    ...headerMeta,
                    rows: streamedRows,
                    clientMs: doneMeta.clientMs,
                    isStreaming: false,
                  };
                  setTabState(tabId, (prev) => ({ ...prev, results: [finished] }));
                  workbench.pushHistory({
                    sessionId: conn.sessionId,
                    sql: finalSql,
                    database: conn.activeProfile.database,
                    tenant: conn.activeProfile.tenant,
                    ok: true,
                    executionMs: doneMeta.clientMs,
                    rowsCount: streamedRows.length,
                    rowsAffected: headerMeta.rowsAffected,
                    lsn: headerMeta.lsn,
                  });
                }
              },
            },
          );
          if (txApi.tx) txApi.touchActivity();
        } else {
          const { data, meta } = await executeQuery(
            conn.activeProfile,
            { sql: finalSql, params: boundParams },
            reqOpts,
          );
          const item: ExecutionResultItem = {
            id: makeResultId(),
            sql: finalSql,
            columns: data.columns,
            rows: data.rows,
            rowsAffected: data.rows_affected,
            lastInsertId: data.last_insert_id,
            lsn: data.lsn,
            nodeRole: data.node_role,
            serverMs: data.execution_ms,
            clientMs: meta.clientMs,
            traceId: meta.traceId,
            routedVia: meta.routedVia,
            newDatabase: data.new_database,
            isExplain: opts?.explain || isExplainStatement(finalSql),
          };
          setTabState(tabId, () => ({
            results: [item],
            activeResultIdx: 0,
            error: null,
            statusMessage: null,
          }));

          if (txApi.tx) {
            txApi.touchActivity();
            if (ctrl?.kind === 'savepoint') txApi.recordManualSavepoint('add', ctrl.name);
            else if (ctrl?.kind === 'rollback_to_savepoint') txApi.recordManualSavepoint('rollback_to', ctrl.name);
            else if (ctrl?.kind === 'release_savepoint') txApi.recordManualSavepoint('release', ctrl.name);
          }

          if (data.new_database) {
            conn.updateActiveProfile({ database: data.new_database });
          }
          if (isWriteOrDdl(finalSql) && !txApi.tx) {
            conn.observeWriteLsn(data.lsn);
          }
          if (isDdlStatement(finalSql) || ctrl?.kind === 'rollback_to_savepoint') {
            void conn.refreshSchema({ minLsnOverride: data.lsn });
          }

          workbench.pushHistory({
            sessionId: conn.sessionId,
            sql: finalSql,
            database: conn.activeProfile.database,
            tenant: conn.activeProfile.tenant,
            ok: true,
            executionMs: data.execution_ms,
            rowsCount: data.rows.length,
            rowsAffected: data.rows_affected,
            lsn: data.lsn,
          });
        }
      } catch (err) {
        handleApiError(tabId, finalSql, err, start);
      } finally {
        setRunningTabId(null);
        abortRef.current = null;
      }
    },
    [conn, currentTabId, handleApiError, paramsOpen, resolveParamsForSql, setTabState, t, txApi, workbench],
  );

  const getTargetSql = useCallback((): string => {
    const sel = editorRef.current?.getSelectionOrCursor();
    if (sel?.selection.trim()) return sel.selection.trim();
    const atCursor = getStatementAtCursor(workbench.activeTab.sql, sel?.cursor ?? cursorInfo.cursor);
    return atCursor?.text ?? workbench.activeTab.sql.trim();
  }, [workbench.activeTab.sql, cursorInfo.cursor]);

  const handleRunActive = useCallback(() => {
    const sql = getTargetSql();
    if (sql) void executeSingleStatement(sql);
  }, [executeSingleStatement, getTargetSql]);

  const handleRunStream = useCallback(() => {
    const sql = getTargetSql();
    if (sql) void executeSingleStatement(sql, { stream: true });
  }, [executeSingleStatement, getTargetSql]);

  const handleExplain = useCallback(() => {
    const sql = getTargetSql();
    if (sql) void executeSingleStatement(sql, { explain: true });
  }, [executeSingleStatement, getTargetSql]);

  const handleRunAll = useCallback(
    async (mode: 'batch' | 'tx_batch') => {
      if (abortRef.current) return;
      const tabId = currentTabId;
      const spans = splitSqlStatements(workbench.activeTab.sql);
      if (spans.length === 0) return;
      if (spans.length === 1) {
        await executeSingleStatement(spans[0].text, { targetTabId: tabId });
        return;
      }

      const start = performance.now();
      const controller = new AbortController();
      abortRef.current = controller;
      setTabState(tabId, () => EMPTY_TAB_RESULT);
      setRunningTabId(tabId);

      try {
        if (txApi.tx) {
          const collected: ExecutionResultItem[] = [];
          let anyDdl = false;
          for (const sp of spans) {
            const { data, meta } = await executeQuery(
              conn.activeProfile,
              { sql: sp.text },
              {
                database: conn.activeProfile.database,
                txId: txApi.tx.txId,
                signal: controller.signal,
              },
            );
            if (isDdlStatement(sp.text)) anyDdl = true;
            if (data.new_database) conn.updateActiveProfile({ database: data.new_database });
            collected.push({
              id: makeResultId(),
              sql: sp.text,
              columns: data.columns,
              rows: data.rows,
              rowsAffected: data.rows_affected,
              lastInsertId: data.last_insert_id,
              lsn: data.lsn,
              nodeRole: data.node_role,
              serverMs: data.execution_ms,
              clientMs: meta.clientMs,
              traceId: meta.traceId,
              routedVia: meta.routedVia,
              newDatabase: data.new_database,
            });
          }
          txApi.touchActivity();
          setTabState(tabId, () => ({
            results: collected,
            activeResultIdx: collected.length - 1,
            error: null,
            statusMessage: null,
          }));
          if (anyDdl) void conn.refreshSchema();
          return;
        }

        const hasDdl = spans.some((s) => isDdlStatement(s.text));
        const hasWrite = spans.some((s) => isWriteOrDdl(s.text));

        if (mode === 'tx_batch') {
          const { data, meta } = await executeTxBatch(
            conn.activeProfile,
            {
              database: conn.activeProfile.database,
              isolation: txApi.isolation,
              statements: spans.map((s) => ({ sql: s.text })),
            },
            { signal: controller.signal },
          );
          const mapped: ExecutionResultItem[] = data.results.map((r, i) => ({
            id: makeResultId(),
            sql: spans[i]?.text ?? '',
            columns: r.columns,
            rows: r.rows,
            rowsAffected: r.rows_affected,
            lastInsertId: r.last_insert_id,
            lsn: data.commit_lsn,
            nodeRole: r.node_role,
            serverMs: data.duration_ms,
            clientMs: meta.clientMs,
            traceId: meta.traceId,
            routedVia: meta.routedVia,
            newDatabase: r.new_database,
          }));
          setTabState(tabId, () => ({
            results: mapped,
            activeResultIdx: mapped.length - 1,
            error: null,
            statusMessage: null,
          }));
          conn.observeWriteLsn(data.commit_lsn);
          if (hasDdl) void conn.refreshSchema({ minLsnOverride: data.commit_lsn });
          workbench.pushHistory({
            sessionId: conn.sessionId,
            sql: `<tx_batch ${spans.length} statements>\n${spans[0].text}`,
            database: conn.activeProfile.database,
            tenant: conn.activeProfile.tenant,
            ok: true,
            executionMs: data.duration_ms,
            rowsCount: mapped.reduce((acc, r) => acc + r.rows.length, 0),
            rowsAffected: mapped.reduce((acc, r) => acc + r.rowsAffected, 0),
            lsn: data.commit_lsn,
          });
        } else {
          const { data, meta } = await executeQueryBatch(
            conn.activeProfile,
            {
              database: conn.activeProfile.database,
              as_of_lsn: conn.asOfLsn,
              min_lsn: conn.asOfLsn === undefined && BigInt(conn.minLsn) > 0n ? conn.minLsn : undefined,
              queries: spans.map((s) => ({ sql: s.text })),
            },
            {
              asOfLsn: conn.asOfLsn,
              minLsn: conn.asOfLsn === undefined && BigInt(conn.minLsn) > 0n ? conn.minLsn : undefined,
              signal: controller.signal,
            },
          );
          const mapped: ExecutionResultItem[] = data.results.map((r, i) => ({
            id: makeResultId(),
            sql: spans[i]?.text ?? '',
            columns: r.columns,
            rows: r.rows,
            rowsAffected: r.rows_affected,
            lastInsertId: r.last_insert_id,
            lsn: r.lsn || data.lsn,
            nodeRole: r.node_role || data.node_role,
            serverMs: data.duration_ms,
            clientMs: meta.clientMs,
            traceId: meta.traceId,
            routedVia: meta.routedVia,
            newDatabase: r.new_database,
          }));
          const lastWithRows = [...mapped].reverse().findIndex((r) => r.columns.length > 0);
          setTabState(tabId, () => ({
            results: mapped,
            activeResultIdx: lastWithRows >= 0 ? mapped.length - 1 - lastWithRows : mapped.length - 1,
            error: null,
            statusMessage: null,
          }));

          const switchedDb = [...data.results].reverse().find((r) => r.new_database)?.new_database;
          if (switchedDb) conn.updateActiveProfile({ database: switchedDb });
          if (hasWrite) conn.observeWriteLsn(data.lsn);
          if (hasDdl) void conn.refreshSchema({ minLsnOverride: data.lsn });

          workbench.pushHistory({
            sessionId: conn.sessionId,
            sql: `<batch ${spans.length} statements>\n${spans[0].text}`,
            database: conn.activeProfile.database,
            tenant: conn.activeProfile.tenant,
            ok: true,
            executionMs: data.duration_ms,
            rowsCount: mapped.reduce((acc, r) => acc + r.rows.length, 0),
            rowsAffected: mapped.reduce((acc, r) => acc + r.rowsAffected, 0),
            lsn: data.lsn,
          });
        }
      } catch (err) {
        handleApiError(tabId, workbench.activeTab.sql, err, start);
      } finally {
        setRunningTabId(null);
        abortRef.current = null;
      }
    },
    [conn, currentTabId, executeSingleStatement, handleApiError, setTabState, txApi, workbench],
  );

  // Global keyboard shortcuts (works even when typing in ParamsDrawer)
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (connModalOpen || shortcutsOpen || e.defaultPrevented || e.isComposing) return;
      if (drawerOpen) {
        if (e.key === 'Escape' && !(e.target as HTMLElement)?.closest('dialog')) setDrawerOpen(false);
        return;
      }
      const mod = e.metaKey || e.ctrlKey;
      if (!mod) return;
      // Let CodeMirror handle its own keybindings when editor itself has focus
      const target = e.target as HTMLElement | null;
      if (target?.closest('.cm-editor, dialog, [data-popover]')) return;

      if (e.key === 'Enter' && e.shiftKey) {
        e.preventDefault();
        void handleRunAll('batch');
      } else if (e.key === 'Enter') {
        e.preventDefault();
        handleRunActive();
      } else if (e.key.toLowerCase() === 'e') {
        e.preventDefault();
        handleExplain();
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [connModalOpen, shortcutsOpen, drawerOpen, handleRunActive, handleRunAll, handleExplain]);

  const handleStop = useCallback(() => {
    abortRef.current?.abort();
  }, []);

  const handleFormat = useCallback(() => {
    workbench.updateActiveSql(formatSql(workbench.activeTab.sql));
  }, [workbench]);

  const handleCloseTab = useCallback(
    (id: string) => {
      workbench.closeTab(id);
      setTabStates((prev) => {
        if (!(id in prev)) return prev;
        const next = { ...prev };
        delete next[id];
        return next;
      });
    },
    [workbench],
  );

  const handlePreviewTable = useCallback(
    (tableName: string) => {
      const q = `SELECT * FROM \`${tableName}\` LIMIT 100;`;
      const newTabId = workbench.addTab(q, tableName);
      void executeSingleStatement(q, { ignoreParams: true, targetTabId: newTabId });
    },
    [executeSingleStatement, workbench],
  );

  const handleLoadSampleSql = useCallback(() => {
    workbench.updateActiveSql(SAMPLE_QUICKSTART_SQL);
    editorRef.current?.focus();
  }, [workbench]);

  const handleInsertText = useCallback((text: string) => {
    editorRef.current?.insertText(text);
  }, []);

  const showTxStatus = useCallback((message: string) => {
    setTabState(currentTabId, (prev) => ({ ...prev, error: null, cancelled: false, statusMessage: message }));
  }, [currentTabId, setTabState]);

  const handleTxBegin = useCallback(async () => {
    setTabState(currentTabId, (prev) => ({ ...prev, error: null, statusMessage: null }));
    try {
      const started = await txApi.begin();
      showTxStatus(`${t('txStarted')} (${started.txId.split('.').pop()?.slice(0, 8)} · read_lsn=${started.readLsn})`);
    } catch (err) {
      handleApiError(currentTabId, 'BEGIN', err, performance.now());
    }
  }, [currentTabId, handleApiError, setTabState, showTxStatus, t, txApi]);

  const handleTxCommit = useCallback(async () => {
    setTabState(currentTabId, (prev) => ({ ...prev, error: null, statusMessage: null }));
    try {
      const res = await txApi.commit();
      if (res) {
        showTxStatus(`${t('txCommitted')} · LSN ${res.commit_lsn} (${res.duration_ms.toFixed(2)}ms)`);
      }
    } catch (err) {
      handleApiError(currentTabId, 'COMMIT', err, performance.now());
    }
  }, [currentTabId, handleApiError, setTabState, showTxStatus, t, txApi]);

  const handleTxRollback = useCallback(async () => {
    setTabState(currentTabId, (prev) => ({ ...prev, error: null, statusMessage: null }));
    try {
      await txApi.rollback();
      showTxStatus(t('txRolledBack'));
    } catch (err) {
      handleApiError(currentTabId, 'ROLLBACK', err, performance.now());
    }
  }, [currentTabId, handleApiError, setTabState, showTxStatus, t, txApi]);

  const handleCreateSavepoint = useCallback(
    async (name: string) => {
      try {
        await txApi.createSavepoint(name);
        showTxStatus(`${t('savepointAdded')} · ${name}`);
      } catch (err) {
        handleApiError(currentTabId, `SAVEPOINT ${name}`, err, performance.now());
      }
    },
    [currentTabId, handleApiError, showTxStatus, t, txApi],
  );

  const handleRollbackToSavepoint = useCallback(
    async (name: string) => {
      try {
        await txApi.rollbackToSavepoint(name);
        showTxStatus(`${t('savepointReverted')} · ${name}`);
      } catch (err) {
        handleApiError(currentTabId, `ROLLBACK TO SAVEPOINT ${name}`, err, performance.now());
      }
    },
    [currentTabId, handleApiError, showTxStatus, t, txApi],
  );

  const handleReleaseSavepoint = useCallback(
    async (name: string) => {
      try {
        await txApi.releaseSavepoint(name);
        showTxStatus(`${t('savepointReleased')} · ${name}`);
      } catch (err) {
        handleApiError(currentTabId, `RELEASE SAVEPOINT ${name}`, err, performance.now());
      }
    },
    [currentTabId, handleApiError, showTxStatus, t, txApi],
  );

  const editorPane = (
    <div className="editor-pane h-full flex flex-col min-h-0" style={{ backgroundColor: 'var(--editor-bg)' }}>
      <EditorTabs
        tabs={workbench.tabs}
        activeTabId={currentTabId}
        runningTabId={runningTabId}
        onSelectTab={workbench.setActiveTabId}
        onAddTab={() => workbench.addTab('')}
        onCloseTab={handleCloseTab}
        onRenameTab={(id, title) => workbench.updateTab(id, { title })}
      />

      {/* Time Travel Banner */}
      {conn.asOfLsn !== undefined && (
        <div
          className="px-3 py-1.5 border-b flex items-center justify-between gap-2 text-[11px] font-medium shrink-0"
          style={{
            backgroundColor: 'var(--amber-soft)',
            borderColor: 'var(--amber)',
            color: 'var(--amber)',
          }}
        >
          <div className="flex items-center gap-2">
            <Clock className="w-3.5 h-3.5 shrink-0" />
            <span>
              {t('timeTravelActive')} · <strong className="font-mono-code">LSN = {conn.asOfLsn}</strong>
            </span>
          </div>
          <button
            type="button"
            onClick={() => conn.setAsOfLsn(undefined)}
            className="flex items-center gap-1 px-2 py-0.5 rounded hover:bg-black/15"
          >
            <X className="w-3 h-3" />
            <span>{t('clearTimeTravel')}</span>
          </button>
        </div>
      )}

      <EditorToolbar
        running={running}
        hasSelection={cursorInfo.hasSelection}
        placeholderCount={placeholderCount}
        paramsOpen={paramsOpen}
        inTransaction={Boolean(txApi.tx)}
        asOfLsn={conn.asOfLsn}
        onRunActive={handleRunActive}
        onRunAllBatch={() => void handleRunAll('batch')}
        onRunAllTxBatch={() => void handleRunAll('tx_batch')}
        onRunStream={handleRunStream}
        onStop={handleStop}
        onExplain={handleExplain}
        onFormat={handleFormat}
        onToggleParams={() => setParamsOpen((o) => !o)}
        txBarSlot={
          <TxBar
            tx={txApi.tx}
            isolation={txApi.isolation}
            readOnly={txApi.readOnly}
            busy={txApi.busy || running}
            remainingSecs={txApi.remainingSecs}
            timeTravelActive={conn.asOfLsn !== undefined}
            onChangeIsolation={txApi.setIsolation}
            onChangeReadOnly={txApi.setReadOnly}
            onBegin={() => void handleTxBegin()}
            onCommit={() => void handleTxCommit()}
            onRollback={() => void handleTxRollback()}
            onCreateSavepoint={(n) => void handleCreateSavepoint(n)}
            onRollbackToSavepoint={(n) => void handleRollbackToSavepoint(n)}
            onReleaseSavepoint={(n) => void handleReleaseSavepoint(n)}
          />
        }
      />

      <ParamsDrawer
        open={paramsOpen}
        detectedCount={placeholderCount}
        params={workbench.activeTab.params}
        rawMode={workbench.activeTab.rawParamsMode}
        rawJson={workbench.activeTab.rawParamsJson}
        onChangeParams={workbench.updateActiveParams}
        onToggleRawMode={(raw) => workbench.updateTab(currentTabId, { rawParamsMode: raw })}
        onChangeRawJson={(json) => workbench.updateTab(currentTabId, { rawParamsJson: json })}
      />

      <div className="relative flex-1 min-h-0 overflow-hidden">
        <SqlEditor
          ref={editorRef}
          tabId={currentTabId}
          placeholder={`-- ${t('sqlPlaceholder')} (${modKey} + Enter)`}
          value={workbench.activeTab.sql}
          schema={conn.schema}
          theme={theme}
          onChange={workbench.updateActiveSql}
          onCursorChange={setCursorInfo}
          onRunActive={handleRunActive}
          onRunAll={() => void handleRunAll('batch')}
          onExplain={handleExplain}
          onFormat={handleFormat}
        />
      </div>
    </div>
  );

  const resultsPane = (
    <ResultsPane
      key={currentTabState.results[currentTabState.activeResultIdx]?.id ?? currentTabId}
      cancelled={currentTabState.cancelled}
      results={currentTabState.results}
      activeResultIdx={currentTabState.activeResultIdx}
      error={currentTabState.error}
      statusMessage={currentTabState.statusMessage}
      running={runningTabId === currentTabId}
      runningElapsedMs={runningElapsedMs}
      onSelectResultIdx={(idx) => setTabState(currentTabId, (prev) => ({ ...prev, activeResultIdx: idx }))}
      onInsertJsonPath={handleInsertText}
    />
  );

  if (conn.failure) {
    const { source, keys } = conn.failure;
    return (
      <main role="alert" className="h-full flex items-center justify-center p-6"
        style={{ backgroundColor: 'var(--bg-canvas)', color: 'var(--text-primary)' }}>
        <section className="max-w-lg space-y-4">
          <h1 className="text-xl font-semibold">{t('generationChanged')}</h1>
          <p className="text-sm">{t('generationReconnectHint')}</p>
          {source && <p className="font-mono-code break-all text-xs">{source.cluster_uuid} · {source.generation}</p>}
          {keys.length > 0 && <p className="text-sm break-all">{t('pendingRequestKeys')} {keys.join(', ')}</p>}
          <button className="primary rounded-md px-4 py-2 text-sm font-medium" type="button"
            onClick={() => window.location.reload()}>
            {t('reconnect')}
          </button>
        </section>
      </main>
    );
  }

  return (
    <div className="h-full w-full flex flex-col overflow-hidden" style={{ backgroundColor: 'var(--bg-canvas)' }}>
      <TopBar
        profile={conn.activeProfile}
        health={conn.health}
        authMe={conn.authMe}
        databases={conn.schema?.databases ?? [conn.activeProfile.database]}
        asOfLsn={conn.asOfLsn}
        minLsn={conn.minLsn}
        recentLsns={recentLsns}
        sidebarOpen={sidebarOpen}
        theme={theme}
        onToggleSidebar={() => narrow ? setDrawerOpen(!drawerOpen) : setSidebarExpanded(!sidebarExpanded)}
        onSelectDatabase={(db) => conn.updateActiveProfile({ database: db })}
        onChangeAsOfLsn={(lsn) => {
          if (lsn !== undefined && txApi.tx) {
            void txApi.rollback();
          }
          conn.setAsOfLsn(lsn);
        }}
        onOpenConnectionModal={() => setConnModalOpen(true)}
        onLogoutSso={conn.logoutSso}
        onOpenShortcuts={() => setShortcutsOpen(true)}
        onToggleTheme={toggleTheme}
      />

      <main className="flex-1 min-h-0 overflow-hidden">
        <SplitPane
          direction="horizontal"
          initialSize={272}
          minSize={200}
          maxSize={460}
          storageKey="simpledb_studio_sidebar_w"
          collapsed={!sidebarOpen}
          onDismiss={narrow ? dismissNarrowSidebar : undefined}
          first={
            <Sidebar
              schema={conn.schema}
              schemaLoading={conn.schemaLoading}
              schemaError={conn.schemaError}
              asOfLsn={conn.asOfLsn}
              activeTxId={txApi.tx?.txId}
              history={workbench.history}
              snippets={workbench.snippets}
              currentSql={workbench.activeTab.sql}
              onRefreshSchema={() => void conn.refreshSchema()}
              onInsertText={(text) => { handleInsertText(text); dismissNarrowSidebar(); }}
              onPreviewTable={(name) => { handlePreviewTable(name); dismissNarrowSidebar(); }}
              onLoadSampleSql={() => { handleLoadSampleSql(); dismissNarrowSidebar(); }}
              onOpenConnectionSettings={() => setConnModalOpen(true)}
              onLoadSql={(sql, title) => {
                dismissNarrowSidebar();
                if (title) workbench.addTab(sql, title);
                else workbench.updateActiveSql(sql);
                editorRef.current?.focus();
              }}
              onRunSql={(sql) => {
                dismissNarrowSidebar();
                workbench.updateActiveSql(sql);
                void executeSingleStatement(sql, { ignoreParams: true });
              }}
              onToggleStarHistory={workbench.toggleStarHistory}
              onClearHistory={workbench.clearHistory}
              onAddSnippet={workbench.addSnippet}
              onDeleteSnippet={workbench.deleteSnippet}
            />
          }
          second={
            <SplitPane
              direction="vertical"
              initialSize={Math.round(Math.min(560, Math.max(270, window.innerHeight * 0.5)))}
              minSize={200}
              maxSize={640}
              storageKey="simpledb_studio_editor_h"
              first={editorPane}
              second={resultsPane}
            />
          }
        />
      </main>

      <StatusBar
        health={conn.health}
        healthStatus={conn.healthStatus}
        endpoint={conn.activeProfile.baseUrl || window.location.origin}
        onRefresh={() => {
          void conn.refreshHealth();
          void conn.refreshSchema();
        }}
        cursor={cursorInfo}
        result={currentTabState.error ? undefined : currentTabState.results[currentTabState.activeResultIdx]}
        minLsn={conn.minLsn}
      />

      <ConnectionModal
        open={connModalOpen}
        profiles={conn.profiles}
        activeProfile={conn.activeProfile}
        oidcConfig={conn.oidcConfig}
        authMe={conn.authMe}
        oidcError={conn.oidcError}
        onStartSsoLogin={conn.startSsoLogin}
        onLogoutSso={conn.logoutSso}
        onClose={() => setConnModalOpen(false)}
        onSelectProfile={conn.setActiveProfileId}
        onSaveProfile={(p) => conn.upsertProfile(p, true)}
        onDeleteProfile={conn.deleteProfile}
      />

      <ShortcutsModal open={shortcutsOpen} onClose={() => setShortcutsOpen(false)} />
    </div>
  );
};
