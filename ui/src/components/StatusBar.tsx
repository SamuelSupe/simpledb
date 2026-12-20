import { useState } from 'react';
import { Check, Copy } from 'lucide-react';
import type { ExecutionResultItem, HealthInfo, Lsn } from '../api/types';
import { useI18n } from '../i18n';
import type { EditorCursorInfo } from './editor/SqlEditor';

interface StatusBarProps {
  health: HealthInfo | null;
  healthStatus: 'connecting' | 'connected' | 'disconnected';
  endpoint: string;
  onRefresh: () => void;
  cursor: EditorCursorInfo;
  result?: ExecutionResultItem;
  minLsn: Lsn;
}

export function StatusBar({ health, healthStatus, endpoint, onRefresh, cursor, result, minLsn }: StatusBarProps) {
  const { t } = useI18n();
  const [copiedTrace, setCopiedTrace] = useState(false);
  const status = healthStatus === 'connected' && health?.status === 'fenced' ? 'fenced' : healthStatus;
  const copyTrace = async () => {
    if (!result?.traceId) return;
    await navigator.clipboard.writeText(result.traceId);
    setCopiedTrace(true);
    window.setTimeout(() => setCopiedTrace(false), 1500);
  };

  return (
    <footer className="studio-status font-mono-code">
      <button type="button" className="node-status" data-status={status} onClick={onRefresh}
        title={`${endpoint} · ${t('refresh')}`}>
        <span className="status-dot" />
        <span>{t(status)}</span>
        {health && (
          <>
            <span className="uppercase">{health.role}</span>
            <span>LSN {health.visible_lsn}</span>
            {health.role === 'router' && health.total_replicas !== undefined && (
              <span>{health.healthy_replicas}/{health.total_replicas}R</span>
            )}
          </>
        )}
      </button>
      {BigInt(minLsn) > 0n && <span title="Read-Your-Writes X-DB-Min-LSN">RYW ≥ {minLsn}</span>}
      {result && (
        <div className="status-details">
          <span className="status-divider" />
          <span>{result.columns.length > 0
            ? `${result.rows.length} ${result.rows.length === 1 ? t('rowSingular') : t('rows')}`
            : `${t('rowsAffected')}: ${result.rowsAffected}`}</span>
          {(result.isStreaming || result.isStreamed) && (
            <span>{t(result.isStreaming ? 'streaming' : 'streamed')}</span>
          )}
          <span>{t('serverTime')} {result.serverMs.toFixed(2)} ms</span>
          <span>{t('totalTime')} {result.clientMs.toFixed(1)} ms</span>
          <span className={health?.visible_lsn === result.lsn && health.role === result.nodeRole && !result.routedVia ? 'max-[760px]:hidden' : undefined}>LSN {result.lsn} · {result.nodeRole.toUpperCase()}{result.routedVia ? ' (routed)' : ''}</span>
          {result.traceId && (
            <button type="button" onClick={copyTrace} className="inline-flex items-center gap-1 hover:underline max-[760px]:ml-auto max-[760px]:pr-1"
              title={`${t('traceId')}: ${result.traceId}`}>
              <span className="max-[760px]:hidden">trace:{result.traceId.slice(0, 10)}</span>
              {copiedTrace ? <Check size={13} /> : <Copy size={13} />}
            </button>
          )}
        </div>
      )}
      <span className="ml-auto shrink-0">
        {cursor.hasSelection
          ? `${t('selectedChars')} ${cursor.selectionLength} · `
          : cursor.stmtCount > 1 ? `${t('stmtLabel')} ${cursor.stmtIndex}/${cursor.stmtCount} · ` : ''}
        Ln {cursor.line}, Col {cursor.col}
      </span>
    </footer>
  );
}
