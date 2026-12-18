import type { Lsn } from '../../api/types';
import React, { useMemo, useState } from 'react';
import {
  Check,
  CheckCircle2,
  Code2,
  Copy,
  GitBranch,
  Loader2,
  MessageSquare,
  Radio,
  Table2,
  Terminal,
} from 'lucide-react';
import type { ExecutionErrorState, ExecutionResultItem } from '../../api/types';
import { useI18n } from '../../i18n';
import { parseExplainPayload } from '../../utils/explain';
import { DataGrid } from './DataGrid';
import { ErrorCard } from './ErrorCard';
import { ExplainView } from './ExplainView';

type ViewMode = 'result' | 'explain' | 'json' | 'messages';

interface ResultsPaneProps {
  results: ExecutionResultItem[];
  activeResultIdx: number;
  error: ExecutionErrorState | null;
  statusMessage: string | null;
  running: boolean;
  runningElapsedMs: number;
  minLsn: Lsn;
  onSelectResultIdx: (idx: number) => void;
  onInsertJsonPath: (expr: string) => void;
}

export const ResultsPane: React.FC<ResultsPaneProps> = ({
  results,
  activeResultIdx,
  error,
  statusMessage,
  running,
  runningElapsedMs,
  minLsn,
  onSelectResultIdx,
  onInsertJsonPath,
}) => {
  const { t } = useI18n();
  const [viewMode, setViewMode] = useState<ViewMode>('result');
  const [copiedTrace, setCopiedTrace] = useState(false);

  const active = results[activeResultIdx] ?? results[0] ?? null;

  const explainPlan = useMemo(() => {
    if (!active) return null;
    if (active.isExplain || (active.columns.length === 1 && active.columns[0].name.toUpperCase() === 'EXPLAIN')) {
      return parseExplainPayload(active.rows);
    }
    return null;
  }, [active]);

  // Auto-switch to Explain tab when an explain result arrives
  React.useEffect(() => {
    if (active?.isExplain && explainPlan) {
      setViewMode('explain');
    } else if (active && viewMode === 'explain' && !explainPlan) {
      setViewMode('result');
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [active?.id]);

  const copyTrace = () => {
    if (!active?.traceId) return;
    void navigator.clipboard.writeText(active.traceId);
    setCopiedTrace(true);
    window.setTimeout(() => setCopiedTrace(false), 1500);
  };

  return (
    <div
      className="h-full flex flex-col min-h-0"
      style={{ backgroundColor: 'var(--bg-surface)' }}
    >
      {/* Header Bar: Result Set Tabs + View Mode Switcher */}
      <div
        className="h-9 shrink-0 flex items-center justify-between gap-2 px-2.5 border-b select-none"
        style={{ backgroundColor: 'var(--bg-panel)', borderColor: 'var(--border-subtle)' }}
      >
        <div className="flex items-center gap-1 overflow-x-auto min-w-0">
          {results.length > 0 ? (
            results.map((r, idx) => {
              const selected = idx === activeResultIdx;
              return (
                <button
                  key={r.id}
                  type="button"
                  onClick={() => onSelectResultIdx(idx)}
                  className="flex items-center gap-1.5 px-2.5 py-1 rounded-md text-[11px] font-medium transition-colors shrink-0"
                  style={
                    selected
                      ? { backgroundColor: 'var(--accent-soft)', color: 'var(--accent)' }
                      : { color: 'var(--text-secondary)' }
                  }
                >
                  {r.isExplain ? (
                    <GitBranch className="w-3 h-3" />
                  ) : r.isStreaming ? (
                    <Radio className="w-3 h-3 animate-pulse" style={{ color: 'var(--violet)' }} />
                  ) : (
                    <Table2 className="w-3 h-3" />
                  )}
                  <span>
                    {r.isExplain
                      ? t('explainTab')
                      : results.length > 1
                        ? `${t('resultTab')} ${idx + 1}`
                        : t('resultTab')}
                  </span>
                  {r.columns.length > 0 && !r.isExplain && (
                    <span className="font-mono-code text-[10px] opacity-80">({r.rows.length})</span>
                  )}
                </button>
              );
            })
          ) : (
            <span className="text-[11px] font-medium px-1" style={{ color: 'var(--text-muted)' }}>
              {t('resultTab')}
            </span>
          )}
          {running && (
            <span
              className="flex items-center gap-1.5 px-2 py-0.5 rounded-md text-[11px] font-mono-code shrink-0"
              style={{ backgroundColor: 'var(--accent-soft)', color: 'var(--accent)' }}
            >
              <Loader2 className="w-3 h-3 animate-spin" />
              <span>
                {t('executing')} {(runningElapsedMs / 1000).toFixed(1)}s
              </span>
            </span>
          )}
        </div>

        {/* View switcher */}
        {active && !error && (
          <div className="flex items-center gap-0.5 shrink-0">
            <button
              type="button"
              onClick={() => setViewMode('result')}
              className="flex items-center gap-1 px-2 py-1 rounded text-[11px] font-medium"
              style={
                viewMode === 'result'
                  ? { backgroundColor: 'var(--bg-surface)', color: 'var(--text-primary)' }
                  : { color: 'var(--text-muted)' }
              }
            >
              <Table2 className="w-3 h-3" />
              <span>{t('resultTab')}</span>
            </button>
            {explainPlan && (
              <button
                type="button"
                onClick={() => setViewMode('explain')}
                className="flex items-center gap-1 px-2 py-1 rounded text-[11px] font-medium"
                style={
                  viewMode === 'explain'
                    ? { backgroundColor: 'var(--bg-surface)', color: 'var(--violet)' }
                    : { color: 'var(--text-muted)' }
                }
              >
                <GitBranch className="w-3 h-3" />
                <span>{t('explainTab')}</span>
              </button>
            )}
            <button
              type="button"
              onClick={() => setViewMode('json')}
              className="flex items-center gap-1 px-2 py-1 rounded text-[11px] font-medium"
              style={
                viewMode === 'json'
                  ? { backgroundColor: 'var(--bg-surface)', color: 'var(--text-primary)' }
                  : { color: 'var(--text-muted)' }
              }
            >
              <Code2 className="w-3 h-3" />
              <span>{t('rawJsonTab')}</span>
            </button>
            <button
              type="button"
              onClick={() => setViewMode('messages')}
              className="flex items-center gap-1 px-2 py-1 rounded text-[11px] font-medium"
              style={
                viewMode === 'messages'
                  ? { backgroundColor: 'var(--bg-surface)', color: 'var(--text-primary)' }
                  : { color: 'var(--text-muted)' }
              }
            >
              <MessageSquare className="w-3 h-3" />
              <span>{t('messagesTab')}</span>
            </button>
          </div>
        )}
      </div>

      {/* Main Result Content */}
      <div className="flex-1 min-h-0 overflow-hidden">
        {error ? (
          <ErrorCard error={error} />
        ) : !active ? (
          <div className="h-full flex flex-col items-center justify-center text-center px-6 gap-2">
            <div
              className="w-10 h-10 rounded-xl flex items-center justify-center"
              style={{ backgroundColor: 'var(--bg-panel)', color: 'var(--text-muted)' }}
            >
              <Terminal className="w-5 h-5" />
            </div>
            {statusMessage ? (
              <div className="flex items-center gap-2 text-[13px] font-medium" style={{ color: 'var(--emerald)' }}>
                <CheckCircle2 className="w-4 h-4" />
                <span>{statusMessage}</span>
              </div>
            ) : (
              <>
                <div className="text-[13px] font-semibold" style={{ color: 'var(--text-primary)' }}>
                  {t('welcomeResultTitle')}
                </div>
                <p className="text-[12px] max-w-md m-0" style={{ color: 'var(--text-muted)' }}>
                  {t('welcomeResultDesc')}
                </p>
              </>
            )}
          </div>
        ) : viewMode === 'explain' && explainPlan ? (
          <ExplainView plan={explainPlan} />
        ) : viewMode === 'json' ? (
          <pre
            className="h-full m-0 p-3.5 overflow-auto text-[12px] font-mono-code select-text"
            style={{ backgroundColor: 'var(--editor-bg)', color: 'var(--text-primary)' }}
          >
            {JSON.stringify(
              {
                columns: active.columns,
                rows: active.rows,
                rows_affected: active.rowsAffected,
                last_insert_id: active.lastInsertId,
                lsn: active.lsn,
                node_role: active.nodeRole,
                execution_ms: active.serverMs,
              },
              null,
              2,
            )}
          </pre>
        ) : viewMode === 'messages' ? (
          <div className="h-full overflow-auto p-4 flex flex-col gap-2.5 text-[12px]">
            {results.map((r, i) => (
              <div
                key={r.id}
                className="rounded-lg border p-3 flex flex-col gap-1"
                style={{ backgroundColor: 'var(--bg-panel)', borderColor: 'var(--border-subtle)' }}
              >
                <div className="flex items-center justify-between gap-2">
                  <div className="flex items-center gap-1.5 font-medium" style={{ color: 'var(--emerald)' }}>
                    <CheckCircle2 className="w-3.5 h-3.5" />
                    <span>
                      #{i + 1} · {r.columns.length > 0 ? `${r.rows.length} ${r.rows.length === 1 ? t('rowSingular') : t('rows')}` : `${t('rowsAffected')}: ${r.rowsAffected}`}
                      {r.lastInsertId !== null ? ` · ${t('lastInsertId')}: ${r.lastInsertId}` : ''}
                    </span>
                  </div>
                  <span className="font-mono-code text-[11px]" style={{ color: 'var(--text-muted)' }}>
                    {r.serverMs.toFixed(2)}ms · LSN {r.lsn} · {r.nodeRole.toUpperCase()}
                  </span>
                </div>
                <pre className="m-0 text-[11px] font-mono-code whitespace-pre-wrap break-all" style={{ color: 'var(--text-secondary)' }}>
                  {r.sql}
                </pre>
              </div>
            ))}
          </div>
        ) : active.columns.length > 0 ? (
          <DataGrid
            columns={active.columns}
            rows={active.rows}
            sql={active.sql}
            onInsertJsonPath={onInsertJsonPath}
          />
        ) : (
          <div className="h-full flex flex-col items-center justify-center p-6 gap-2">
            <div
              className="flex items-center gap-2 px-4 py-2.5 rounded-lg border text-[13px] font-medium"
              style={{
                backgroundColor: 'var(--emerald-soft)',
                borderColor: 'var(--emerald)',
                color: 'var(--emerald)',
              }}
            >
              <CheckCircle2 className="w-4 h-4" />
              <span>
                {t('affectedSummary')} · {t('rowsAffected')}: <strong className="font-mono-code">{active.rowsAffected}</strong>
                {active.lastInsertId !== null && (
                  <>
                    {' '}· {t('lastInsertId')}: <strong className="font-mono-code">{active.lastInsertId}</strong>
                  </>
                )}
              </span>
            </div>
            {active.newDatabase && (
              <div className="text-[12px] font-mono-code" style={{ color: 'var(--accent)' }}>
                Switched database → {active.newDatabase}
              </div>
            )}
          </div>
        )}
      </div>

      {/* Telemetry Footer */}
      <footer
        className="h-7 shrink-0 flex items-center justify-between gap-3 px-3 border-t text-[11px] font-mono-code select-none overflow-x-auto"
        style={{
          backgroundColor: 'var(--bg-panel)',
          borderColor: 'var(--border-subtle)',
          color: 'var(--text-muted)',
        }}
      >
        <div className="flex items-center gap-3 shrink-0">
          {active ? (
            <>
              <span style={{ color: 'var(--text-primary)' }}>
                {active.columns.length > 0
                  ? `${active.rows.length} ${active.rows.length === 1 ? t('rowSingular') : t('rows')}`
                  : `${t('rowsAffected')}: ${active.rowsAffected}`}
              </span>
              {active.isStreaming && (
                <span style={{ color: 'var(--violet)' }}>{t('streaming')}</span>
              )}
              {active.isStreamed && !active.isStreaming && (
                <span style={{ color: 'var(--violet)' }}>{t('streamed')}</span>
              )}
              <span>
                {t('serverTime')}: {active.serverMs.toFixed(2)}ms
              </span>
              <span>
                {t('totalTime')}: {active.clientMs.toFixed(1)}ms
              </span>
              <span>LSN: {active.lsn}</span>
              <span className="uppercase">
                {active.nodeRole}
                {active.routedVia ? ' (routed)' : ''}
              </span>
            </>
          ) : (
            <span>{statusMessage || 'SimpleDB Studio'}</span>
          )}
        </div>

        <div className="flex items-center gap-3 shrink-0">
          {BigInt(minLsn) > 0n && <span title="Read-Your-Writes X-DB-Min-LSN watermark">RYW ≥ {minLsn}</span>}
          {active?.traceId && (
            <button
              type="button"
              onClick={copyTrace}
              className="flex items-center gap-1 hover:underline"
              style={{ color: 'var(--text-secondary)' }}
              title={`${t('traceId')}: ${active.traceId}`}
            >
              <span>trace:{active.traceId.slice(0, 10)}</span>
              {copiedTrace ? <Check className="w-3 h-3" style={{ color: 'var(--emerald)' }} /> : <Copy className="w-3 h-3" />}
            </button>
          )}
        </div>
      </footer>
    </div>
  );
};
