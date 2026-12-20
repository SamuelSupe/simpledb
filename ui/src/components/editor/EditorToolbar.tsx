import { modKey } from '../ShortcutsModal';
import { usePopover } from '../usePopover';
import type { Lsn } from '../../api/types';
import React from 'react';
import {
  ChevronDown,
  GitBranch,
  Layers,
  Play,
  Radio,
  SlidersHorizontal,
  Square,
  Wand2,
  Zap,
} from 'lucide-react';
import { useI18n } from '../../i18n';

interface EditorToolbarProps {
  running: boolean;
  hasSelection: boolean;
  placeholderCount: number;
  paramsOpen: boolean;
  inTransaction: boolean;
  asOfLsn?: Lsn;
  onRunActive: () => void;
  onRunAllBatch: () => void;
  onRunAllTxBatch: () => void;
  onRunStream: () => void;
  onStop: () => void;
  onExplain: () => void;
  onFormat: () => void;
  onToggleParams: () => void;
  txBarSlot: React.ReactNode;
}

export const EditorToolbar: React.FC<EditorToolbarProps> = ({
  running,
  hasSelection,
  placeholderCount,
  paramsOpen,
  inTransaction,
  asOfLsn,
  onRunActive,
  onRunAllBatch,
  onRunAllTxBatch,
  onRunStream,
  onStop,
  onExplain,
  onFormat,
  onToggleParams,
  txBarSlot,
}) => {
  const { t } = useI18n();
  const { ref: menuRef, open: menuOpen, setOpen: setMenuOpen } = usePopover();

  return (
    <div className="editor-toolbar">
      <div className="editor-actions">
        {running ? (
          <button
            type="button"
            onClick={onStop}
            title={t('stop')}
            className="tool stop-query"
          >
            <Square className="w-3 h-3 fill-current" />
            <span>{t('stop')}</span>
          </button>
        ) : (
          <div className="run-group relative flex items-center" ref={menuRef} data-popover>
            <button
              type="button"
              onClick={onRunActive}
              title={`${t('runStatement')} (${modKey} + Enter)`}
              className="primary run-button"
            >
              <Play size={14} className="fill-current" />
              <span>{hasSelection ? t('runSelection') : t('run')}</span>
            </button>
            <button
              type="button"
              onClick={() => setMenuOpen((o) => !o)}
              aria-label={t('moreRunOptions')}
              aria-expanded={menuOpen}
              className="primary run-dropdown"
            >
              <ChevronDown size={15} />
            </button>

            {menuOpen && (
              <div
                className="absolute left-0 top-full mt-1 w-[254px] rounded-lg border shadow-xl py-1 z-40 max-h-[min(190px,35vh)] overflow-auto"
                style={{
                  backgroundColor: 'var(--bg-elevated)',
                  borderColor: 'var(--border-strong)',
                }}
              >
                <button
                  type="button"
                  onClick={() => {
                    setMenuOpen(false);
                    onRunActive();
                  }}
                  className="w-full flex items-center justify-between px-3 py-1.5 text-[12px] hover:bg-[var(--bg-hover)] text-left"
                  style={{ color: 'var(--text-primary)' }}
                >
                  <span className="flex items-center gap-2">
                    <Play className="w-3.5 h-3.5" style={{ color: 'var(--emerald)' }} />
                    {t('runStatement')}
                  </span>
                  <span className="text-[10px] font-mono-code" style={{ color: 'var(--text-muted)' }}>{modKey}↵</span>
                </button>
                <button
                  type="button"
                  onClick={() => {
                    setMenuOpen(false);
                    onRunAllBatch();
                  }}
                  className="w-full flex items-center justify-between px-3 py-1.5 text-[12px] hover:bg-[var(--bg-hover)] text-left"
                  style={{ color: 'var(--text-primary)' }}
                >
                  <span className="flex items-center gap-2">
                    <Layers className="w-3.5 h-3.5" style={{ color: 'var(--accent-text)' }} />
                    {t('runAllBatch')}
                  </span>
                  <span className="text-[10px] font-mono-code" style={{ color: 'var(--text-muted)' }}>{modKey}⇧↵</span>
                </button>
                <button
                  type="button"
                  disabled={inTransaction || asOfLsn !== undefined}
                  onClick={() => {
                    setMenuOpen(false);
                    onRunAllTxBatch();
                  }}
                  className="w-full flex items-center gap-2 px-3 py-1.5 text-[12px] hover:bg-[var(--bg-hover)] text-left disabled:opacity-40"
                  style={{ color: 'var(--text-primary)' }}
                >
                  <Zap className="w-3.5 h-3.5" style={{ color: 'var(--amber)' }} />
                  <span>{t('runAllTxBatch')}</span>
                </button>
                <div className="my-1 border-t" style={{ borderColor: 'var(--border-subtle)' }} />
                <button
                  type="button"
                  onClick={() => {
                    setMenuOpen(false);
                    onRunStream();
                  }}
                  className="w-full flex items-center gap-2 px-3 py-1.5 text-[12px] hover:bg-[var(--bg-hover)] text-left"
                  style={{ color: 'var(--text-primary)' }}
                >
                  <Radio className="w-3.5 h-3.5" style={{ color: 'var(--violet)' }} />
                  <span>{t('runStream')}</span>
                </button>
              </div>
            )}
          </div>
        )}

        <button
          type="button"
          disabled={running}
          onClick={onRunAllBatch}
          title={`${t('runAllBatch')} (${modKey} + Shift + Enter)`}
          className="tool run-all"
        >
          <Layers />
          <span>{t('runAllBatch')}</span>
        </button>
        <span className="toolbar-divider" />
        <button
          type="button"
          disabled={running}
          onClick={onExplain}
          title={`${t('explain')} (${modKey} + E)`}
          className="tool"
        >
          <GitBranch />
          <span>{t('explain')}</span>
        </button>
        <button
          type="button"
          onClick={onFormat}
          title={`${t('format')} (Shift + Alt + F)`}
          className="tool"
        >
          <Wand2 />
          <span>{t('format')}</span>
        </button>
        <button
          type="button"
          onClick={onToggleParams}
          title={t('params')}
          aria-pressed={paramsOpen}
          className="tool"
        >
          <SlidersHorizontal />
          <span>{t('params')}</span>
          {placeholderCount > 0 && (
            <strong className="primary px-1.5 rounded text-[11px] font-mono-code">
              {placeholderCount}
            </strong>
          )}
        </button>
      </div>

      <div className="flex items-center">{txBarSlot}</div>
    </div>
  );
};
