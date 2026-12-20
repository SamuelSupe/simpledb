import React, { useLayoutEffect, useMemo, useRef, useState } from 'react';
import {
  CheckCircle2,
  CircleStop,
  AlertCircle,
  Code2,
  GitBranch,
  Loader2,
  MessageSquare,
  Radio,
  Table2,
  MousePointer2,
} from 'lucide-react';
import type { ExecutionErrorState, ExecutionResultItem } from '../../api/types';
import { useI18n } from '../../i18n';
import { parseExplainPayload } from '../../utils/explain';
import { modKey } from '../ShortcutsModal';
import { DataGrid } from './DataGrid';
import { ErrorCard } from './ErrorCard';
import { ExplainView } from './ExplainView';

type ViewMode = 'result' | 'explain' | 'json' | 'messages';

interface ResultsPaneProps {
  results: ExecutionResultItem[];
  activeResultIdx: number;
  error: ExecutionErrorState | null;
  statusMessage: string | null;
  cancelled?: boolean;
  running: boolean;
  runningElapsedMs: number;
  onSelectResultIdx: (idx: number) => void;
  onInsertJsonPath: (expr: string) => void;
}

export const ResultsPane: React.FC<ResultsPaneProps> = ({
  results,
  activeResultIdx,
  error,
  statusMessage,
  cancelled,
  running,
  runningElapsedMs,
  onSelectResultIdx,
  onInsertJsonPath,
}) => {
  const { t } = useI18n();
  const active = results[activeResultIdx] ?? results[0] ?? null;

  const activeTab = useRef<HTMLButtonElement>(null);
  useLayoutEffect(() => {
    const button = activeTab.current;
    if (!button?.parentElement) return;
    const observer = new ResizeObserver(() => {
      button.scrollIntoView({ inline: 'nearest', block: 'nearest' });
    });
    observer.observe(button.parentElement);
    return () => observer.disconnect();
  }, [active?.id]);

  const explainPlan = useMemo(() => {
    if (!active) return null;
    if (active.isExplain || (active.columns.length === 1 && active.columns[0].name.toUpperCase() === 'EXPLAIN')) {
      return parseExplainPayload(active.rows);
    }
    return null;
  }, [active]);

  const [viewMode, setViewMode] = useState<ViewMode>(active?.isExplain && explainPlan ? 'explain' : 'result');

  const modes = [
    { id: 'result', label: t('gridView'), Icon: Table2 },
    { id: 'explain', label: t('explainTab'), Icon: GitBranch },
    { id: 'json', label: t('rawJsonTab'), Icon: Code2 },
    { id: 'messages', label: t('messagesTab'), Icon: MessageSquare },
  ] as const;

  return (
    <div
      className="results-pane h-full flex flex-col min-h-0"
      style={{ backgroundColor: 'var(--bg-surface)' }}
    >
      {/* Header Bar: Result Set Tabs + View Mode Switcher */}
      <div className="tab-strip results-header">
        <div className="tab-scroll flex h-full items-center min-w-0">
          {error ? (
            <span className="tab-link" style={{ color: 'var(--rose)' }}>
              <AlertCircle />{t('errorTitle')}
            </span>
          ) : results.length > 0 ? (
            results.map((r, idx) => {
              const selected = idx === activeResultIdx;
              return (
                <button
                  key={r.id}
                  ref={selected ? activeTab : undefined}
                  type="button"
                  onClick={() => onSelectResultIdx(idx)}
                  className="tab-link"
                  aria-pressed={selected}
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
                    <span className="font-mono-code text-[11px]">({r.rows.length})</span>
                  )}
                </button>
              );
            })
          ) : (
            <span className="tab-link is-active">
              <Table2 />{t('resultTab')}
            </span>
          )}
          {running && (
            <span
              className="flex items-center gap-1.5 px-2 py-0.5 rounded-md text-[11px] font-mono-code shrink-0"
              style={{ backgroundColor: 'var(--accent-soft)', color: 'var(--accent-text)' }}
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
          <div className="result-modes">
            {modes.map(({ id, label, Icon }) => (id !== 'explain' || explainPlan) && (
              <button
                type="button"
                key={id}
                aria-pressed={viewMode === id}
                aria-label={label}
                title={label}
                onClick={() => setViewMode(id)}
              >
                <Icon size={14} />
                <span>{label}</span>
              </button>
            ))}
          </div>
        )}
      </div>

      {statusMessage && active && !error && (
        <div role="status" className="flex items-center gap-2 px-4 py-1.5 text-xs bg-[var(--emerald-soft)] text-[var(--emerald)]">
          <CheckCircle2 size={15} className="shrink-0" />
          <span className="truncate" title={statusMessage}>{statusMessage}</span>
        </div>
      )}

      {/* Main Result Content */}
      <div className="flex-1 min-h-0 overflow-hidden">
        {error ? (
          <ErrorCard error={error} />
        ) : !active ? (
          <div className="empty-result">
            {cancelled ? (
              <div role="status" className="flex items-center gap-2">
                <CircleStop size={18} />{t('queryCancelled')}
              </div>
            ) : statusMessage ? (
              <div className="flex items-center gap-2 font-medium" style={{ color: 'var(--emerald)' }}>
                <CheckCircle2 size={18} />
                <span>{statusMessage}</span>
              </div>
            ) : running ? (
              <Loader2 size={24} className="animate-spin" />
            ) : (
              <>
                <div className="result-preview" aria-hidden="true">
                  <Table2 size={54} strokeWidth={1} />
                  <MousePointer2 size={26} />
                </div>
                <h2>{t('welcomeResultTitle')}</h2>
                <div className="shortcut-hints">
                  <span>{t('runStatement')} <kbd>{modKey}</kbd><kbd>Enter</kbd></span>
                  <span>{t('runAllBatch')} <kbd>{modKey}</kbd><kbd>Shift</kbd><kbd>Enter</kbd></span>
                  <span>{t('explain')} <kbd>{modKey}</kbd><kbd>E</kbd></span>
                </div>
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
                <div className="flex flex-wrap items-center justify-between gap-2">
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
              <div className="text-[12px] font-mono-code" style={{ color: 'var(--accent-text)' }}>
                {t('dbSwitched')} → {active.newDatabase}
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  );
};
