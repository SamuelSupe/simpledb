import React, { useState } from 'react';
import { Check, Copy } from 'lucide-react';
import type { ExecutionErrorState } from '../../api/types';
import { useI18n } from '../../i18n';

interface ErrorCardProps {
  error: ExecutionErrorState;
}

export const ErrorCard: React.FC<ErrorCardProps> = ({ error }) => {
  const { t } = useI18n();
  const [copiedTrace, setCopiedTrace] = useState(false);

  const copyTrace = () => {
    if (!error.traceId) return;
    void navigator.clipboard.writeText(error.traceId);
    setCopiedTrace(true);
    window.setTimeout(() => setCopiedTrace(false), 1500);
  };

  return (
    <div role="alert" className="p-3 sm:p-4 h-full overflow-auto">
      <div
        className="rounded-lg border p-3 sm:p-4 max-w-3xl"
        style={{
          backgroundColor: 'var(--rose-soft)',
          borderColor: 'var(--rose)',
        }}
      >
        <div className="flex flex-wrap items-center gap-2 mb-2 empty:hidden">
          <div className="flex flex-wrap items-center gap-2 font-semibold text-[12px] empty:hidden" style={{ color: 'var(--rose)' }}>
            {error.code !== undefined && (
              <span className="px-1.5 py-0.5 rounded font-mono-code text-[11px] bg-[var(--bg-surface)] border border-[var(--border-subtle)] whitespace-nowrap">
                ERROR {error.code}
              </span>
            )}
            {error.sqlState && (
              <span className="px-1.5 py-0.5 rounded font-mono-code text-[11px] bg-[var(--bg-surface)] border border-[var(--border-subtle)] whitespace-nowrap">
                SQLSTATE {error.sqlState}
              </span>
            )}
          </div>
          {error.retryable !== undefined && (
            <span
              className="ml-auto whitespace-nowrap px-2 py-0.5 rounded text-[11px] font-semibold"
              style={{
                backgroundColor: error.retryable ? 'var(--amber-soft)' : 'transparent',
                color: error.retryable ? 'var(--amber)' : 'var(--rose)',
              }}
            >
              {error.retryable ? t('errorRetryable') : t('errorNonRetryable')}
            </span>
          )}
        </div>

        <div
          className="font-mono-code text-[12px] leading-relaxed whitespace-pre-wrap break-words select-text mb-3"
          style={{ color: 'var(--text-primary)' }}
        >
          {error.message}
        </div>

        <div className="flex items-center flex-wrap gap-3 text-[11px] font-mono-code" style={{ color: 'var(--text-secondary)' }}>
          {error.status > 0 && <span>HTTP {error.status}</span>}
          <span>{error.clientMs.toFixed(1)} ms</span>
          {error.traceId && (
            <button
              type="button"
              onClick={copyTrace}
              className="flex min-w-0 items-center gap-1 break-all text-left hover:underline"
              style={{ color: 'var(--text-primary)' }}
            >
              <span>
                {t('traceId')}: {error.traceId}
              </span>
              {copiedTrace ? <Check className="w-3 h-3" style={{ color: 'var(--emerald)' }} /> : <Copy className="w-3 h-3" />}
            </button>
          )}
        </div>
      </div>
    </div>
  );
};
