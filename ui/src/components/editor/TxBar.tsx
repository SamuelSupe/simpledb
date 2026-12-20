import { usePopover } from '../usePopover';
import React, { useState } from 'react';
import {
  BookmarkPlus,
  Check,
  ChevronDown,
  Lock,
  RotateCcw,
  Shield,
  Settings2,
  Undo2,
  X,
} from 'lucide-react';
import type { ActiveTransactionState, IsolationLevel } from '../../api/types';
import { useI18n } from '../../i18n';

interface TxBarProps {
  tx: ActiveTransactionState | null;
  isolation: IsolationLevel;
  readOnly: boolean;
  busy: boolean;
  remainingSecs: number;
  timeTravelActive: boolean;
  onChangeIsolation: (iso: IsolationLevel) => void;
  onChangeReadOnly: (ro: boolean) => void;
  onBegin: () => void;
  onCommit: () => void;
  onRollback: () => void;
  onCreateSavepoint: (name: string) => void;
  onRollbackToSavepoint: (name: string) => void;
  onReleaseSavepoint: (name: string) => void;
}

export const TxBar: React.FC<TxBarProps> = ({
  tx,
  isolation,
  readOnly,
  busy,
  remainingSecs,
  timeTravelActive,
  onChangeIsolation,
  onChangeReadOnly,
  onBegin,
  onCommit,
  onRollback,
  onCreateSavepoint,
  onRollbackToSavepoint,
  onReleaseSavepoint,
}) => {
  const { t } = useI18n();
  const { ref: spRef, open: spOpen, setOpen: setSpOpen } = usePopover();
  const { ref: optionsRef, open: optionsOpen, setOpen: setOptionsOpen } = usePopover();
  const [spName, setSpName] = useState('sp1');

  if (!tx) {
    return (
      <div className="tx-controls relative flex items-center gap-1.5 text-[11px]" ref={optionsRef} data-popover>
        <button
          type="button"
          className="icon-tool tx-options-trigger"
          aria-expanded={optionsOpen}
          data-configured={readOnly || isolation !== 'repeatable_read'}
          title={t('txSettings')}
          disabled={busy || timeTravelActive}
          onClick={() => setOptionsOpen((value) => !value)}
        >
          <Settings2 />
        </button>
        <div className="tx-options flex items-center gap-1.5" data-open={optionsOpen}>
          <div className="isolation-picker relative flex items-center shrink-0">
            <select
              aria-label={t('isolation')}
              value={isolation}
              disabled={timeTravelActive}
              onChange={(e) => onChangeIsolation(e.target.value as IsolationLevel)}
              className="custom-select h-[32px] pl-2.5 pr-6 rounded-md border text-[12px] whitespace-nowrap disabled:opacity-40"
              style={{
                backgroundColor: 'var(--bg-input)',
                borderColor: 'var(--border-subtle)',
                color: 'var(--text-secondary)',
              }}
            >
              <option value="repeatable_read">REPEATABLE READ</option>
              <option value="strict_snapshot">STRICT SNAPSHOT</option>
              <option value="read_committed">READ COMMITTED</option>
            </select>
            <ChevronDown
              className="w-3 h-3 pointer-events-none absolute right-1.5"
              style={{ color: 'var(--text-muted)' }}
            />
          </div>
          <label
            className="read-only-option flex items-center gap-1.5 px-1.5 text-[12px] cursor-pointer"
            style={{ color: 'var(--text-secondary)' }}
          >
            <input
              type="checkbox"
              checked={readOnly}
              disabled={timeTravelActive}
              onChange={(e) => onChangeReadOnly(e.target.checked)}
            />
            <span>{t('readOnly')}</span>
          </label>
        </div>
        <button
          type="button"
          disabled={busy || timeTravelActive}
          title={timeTravelActive ? t('txReadOnlyBlocked') : t('beginTx')}
          onClick={() => { setOptionsOpen(false); onBegin(); }}
          className="tool begin-tx"
        >
          <Shield />
          <span>{t('beginTx')}</span>
        </button>
      </div>
    );
  }

  const shortTxId = tx.txId.split('.').pop()?.slice(0, 8) ?? tx.txId.slice(0, 8);
  const expiringSoon = remainingSecs > 0 && remainingSecs <= 10;

  return (
    <div className="tx-active relative flex items-center gap-1.5 flex-wrap">
      {/* Active Tx Status Pill */}
      <div
        className="tx-info flex items-center gap-1.5 px-2 py-1 rounded-md border text-[11px] font-mono-code"
        style={{
          backgroundColor: 'var(--amber-soft)',
          borderColor: 'var(--amber)',
          color: 'var(--amber)',
        }}
        title={`tx_id: ${tx.txId}\nisolation: ${tx.isolation}\nread_lsn: ${tx.readLsn}`}
      >
        <Lock className="w-3 h-3 shrink-0" />
        <span className="font-semibold">TX {shortTxId}</span>
        <span className="opacity-70">@{tx.readLsn}</span>
        <span
          className="px-1 rounded text-[10px] font-bold"
          style={{
            backgroundColor: expiringSoon ? 'var(--rose-soft)' : 'rgba(0,0,0,0.15)',
            color: expiringSoon ? 'var(--rose)' : 'inherit',
          }}
        >
          {remainingSecs}s
        </span>
      </div>

      {/* Savepoints Popover */}
      <div data-popover ref={spRef}>
        <button
          type="button"
          aria-expanded={spOpen}
          disabled={busy}
          onClick={() => {
            setSpName(`sp${tx.savepoints.length + 1}`);
            setSpOpen((o) => !o);
          }}
          className="flex items-center gap-1 px-2 py-1 rounded-md border text-[11px] font-medium hover:bg-[var(--bg-hover)]"
          style={{
            backgroundColor: 'var(--bg-panel)',
            borderColor: 'var(--border-strong)',
            color: 'var(--text-primary)',
          }}
        >
          <BookmarkPlus className="w-3.5 h-3.5" style={{ color: 'var(--accent-text)' }} />
          <span>{t('savepoints')}</span>
          {tx.savepoints.length > 0 && (
            <span className="font-mono-code text-[10px] px-1 rounded" style={{ backgroundColor: 'var(--accent-soft)', color: 'var(--accent-text)' }}>
              {tx.savepoints.length}
            </span>
          )}
          <ChevronDown className="w-3 h-3" />
        </button>

        {spOpen && (
          <div
            className="savepoints-popup overflow-auto max-h-[min(240px,45dvh)] absolute right-0 top-full mt-1 w-64 rounded-lg border p-2.5 shadow-xl z-40"
            style={{ backgroundColor: 'var(--bg-elevated)', borderColor: 'var(--border-strong)' }}
          >
            <div className="text-[11px] font-semibold mb-1.5" style={{ color: 'var(--text-primary)' }}>
              {t('addSavepoint')}
            </div>
            <div className="flex gap-1.5 mb-2">
              <input
                type="text"
                value={spName}
                onChange={(e) => setSpName(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === 'Enter' && !busy && !e.nativeEvent.isComposing && spName.trim()) {
                    onCreateSavepoint(spName);
                    setSpName(`sp${tx.savepoints.length + 2}`);
                  }
                }}
                placeholder={t('savepointPlaceholder')}
                className="flex-1 min-w-0 px-2 py-1 rounded border text-[12px] font-mono-code outline-none focus:border-[var(--focus)]"
                style={{
                  backgroundColor: 'var(--bg-input)',
                  borderColor: 'var(--border-strong)',
                  color: 'var(--text-primary)',
                }}
              />
              <button
                type="button"
                aria-label={t('addSavepoint')}
                disabled={busy || !spName.trim()}
                onClick={() => {
                  onCreateSavepoint(spName);
                  setSpName(`sp${tx.savepoints.length + 2}`);
                }}
                className="primary px-2.5 py-1 rounded text-[11px] font-medium disabled:opacity-40"
              >
                +
              </button>
            </div>
            {tx.savepoints.length > 0 && (
              <div className="flex flex-col gap-1 border-t pt-2" style={{ borderColor: 'var(--border-subtle)' }}>
                {tx.savepoints.map((sp) => (
                  <div
                    key={sp}
                    className="flex items-center justify-between gap-1 px-1.5 py-1 rounded text-[11px]"
                    style={{ backgroundColor: 'var(--bg-panel)' }}
                  >
                    <span className="font-mono-code font-medium truncate" style={{ color: 'var(--text-primary)' }}>
                      {sp}
                    </span>
                    <div className="flex items-center gap-1 shrink-0">
                      <button
                        type="button"
                        disabled={busy}
                        onClick={() => onRollbackToSavepoint(sp)}
                        title={t('rollbackToSp')}
                        className="flex items-center gap-0.5 px-1.5 py-0.5 rounded text-[10px] hover:opacity-80"
                        style={{ backgroundColor: 'var(--amber-soft)', color: 'var(--amber)' }}
                      >
                        <Undo2 className="w-3 h-3" />
                        <span>{t('rollbackToSp')}</span>
                      </button>
                      <button
                        type="button"
                        disabled={busy}
                        onClick={() => onReleaseSavepoint(sp)}
                        title={t('releaseSp')}
                        className="p-0.5 rounded hover:bg-[var(--bg-hover)]"
                        style={{ color: 'var(--text-muted)' }}
                      >
                        <X className="w-3 h-3" />
                      </button>
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        )}
      </div>

      {/* Commit & Rollback */}
      <button
        type="button"
        disabled={busy}
        onClick={onCommit}
        className="flex items-center gap-1 px-2.5 py-1 rounded-md text-[12px] font-semibold hover:opacity-90 disabled:opacity-50"
        style={{ backgroundColor: 'var(--emerald)', color: 'var(--bg-surface)' }}
      >
        <Check className="w-3.5 h-3.5" />
        <span>{t('commit')}</span>
      </button>
      <button
        type="button"
        disabled={busy}
        onClick={onRollback}
        className="flex items-center gap-1 px-2.5 py-1 rounded-md text-[12px] font-semibold hover:opacity-90 disabled:opacity-50"
        style={{ backgroundColor: 'var(--rose)', color: 'var(--bg-surface)' }}
      >
        <RotateCcw className="w-3.5 h-3.5" />
        <span>{t('rollback')}</span>
      </button>
    </div>
  );
};
