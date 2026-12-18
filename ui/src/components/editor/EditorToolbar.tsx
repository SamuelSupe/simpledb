import type { Lsn } from '../../api/types';
import React, { useEffect, useRef, useState } from 'react';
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
  const [menuOpen, setMenuOpen] = useState(false);
  const menuRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!menuOpen) return;
    const onClick = (e: MouseEvent) => {
      if (menuRef.current && !menuRef.current.contains(e.target as Node)) setMenuOpen(false);
    };
    document.addEventListener('mousedown', onClick);
    return () => document.removeEventListener('mousedown', onClick);
  }, [menuOpen]);

  return (
    <div
      className="min-h-10 shrink-0 flex flex-wrap items-center justify-between gap-2 px-2.5 py-1.5 border-b select-none"
      style={{
        backgroundColor: 'var(--bg-surface)',
        borderColor: 'var(--border-subtle)',
      }}
    >
      {/* Left: Execution buttons */}
      <div className="flex items-center gap-1.5 flex-wrap">
        {running ? (
          <button
            type="button"
            onClick={onStop}
            className="flex items-center gap-1.5 px-3 py-1 rounded-md text-[12px] font-semibold text-white transition-opacity hover:opacity-90"
            style={{ backgroundColor: 'var(--rose)' }}
          >
            <Square className="w-3 h-3 fill-current" />
            <span>{t('stop')}</span>
          </button>
        ) : (
          <div className="relative flex items-center" ref={menuRef}>
            <button
              type="button"
              onClick={onRunActive}
              title="Cmd/Ctrl + Enter"
              className="flex items-center gap-1.5 pl-3 pr-2.5 py-1 rounded-l-md text-[12px] font-semibold text-white transition-opacity hover:opacity-90"
              style={{ backgroundColor: 'var(--emerald)' }}
            >
              <Play className="w-3.5 h-3.5 fill-current" />
              <span>{hasSelection ? t('runSelection') : t('run')}</span>
            </button>
            <button
              type="button"
              onClick={() => setMenuOpen((o) => !o)}
              aria-label="More run options"
              className="px-1.5 py-1 rounded-r-md text-white border-l border-white/25 transition-opacity hover:opacity-90"
              style={{ backgroundColor: 'var(--emerald)' }}
            >
              <ChevronDown className="w-3.5 h-3.5" />
            </button>

            {menuOpen && (
              <div
                className="absolute left-0 top-full mt-1 w-56 rounded-lg border shadow-xl py-1 z-40"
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
                  <span className="text-[10px] font-mono-code" style={{ color: 'var(--text-muted)' }}>⌘↵</span>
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
                    <Layers className="w-3.5 h-3.5" style={{ color: 'var(--accent)' }} />
                    {t('runAllBatch')}
                  </span>
                  <span className="text-[10px] font-mono-code" style={{ color: 'var(--text-muted)' }}>⌘⇧↵</span>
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
          title={`${t('runAllBatch')} (Cmd/Ctrl + Shift + Enter)`}
          className="hidden sm:flex items-center gap-1.5 px-2.5 py-1 rounded-md border text-[12px] font-medium transition-colors hover:bg-[var(--bg-hover)] disabled:opacity-50"
          style={{
            backgroundColor: 'var(--bg-panel)',
            borderColor: 'var(--border-subtle)',
            color: 'var(--text-primary)',
          }}
        >
          <Layers className="w-3.5 h-3.5" style={{ color: 'var(--accent)' }} />
          <span>{t('runAllBatch')}</span>
        </button>

        <button
          type="button"
          disabled={running}
          onClick={onExplain}
          title={`${t('explain')} (Cmd/Ctrl + E)`}
          className="flex items-center gap-1.5 px-2.5 py-1 rounded-md border text-[12px] font-medium transition-colors hover:bg-[var(--bg-hover)] disabled:opacity-50"
          style={{
            backgroundColor: 'var(--bg-panel)',
            borderColor: 'var(--border-subtle)',
            color: 'var(--text-primary)',
          }}
        >
          <GitBranch className="w-3.5 h-3.5" style={{ color: 'var(--violet)' }} />
          <span>{t('explain')}</span>
        </button>

        <button
          type="button"
          onClick={onFormat}
          title={`${t('format')} (Shift + Alt + F)`}
          className="flex items-center gap-1.5 px-2 py-1 rounded-md border text-[12px] transition-colors hover:bg-[var(--bg-hover)]"
          style={{
            backgroundColor: 'var(--bg-panel)',
            borderColor: 'var(--border-subtle)',
            color: 'var(--text-secondary)',
          }}
        >
          <Wand2 className="w-3.5 h-3.5" />
          <span className="hidden lg:inline">{t('format')}</span>
        </button>

        <button
          type="button"
          onClick={onToggleParams}
          className="flex items-center gap-1.5 px-2.5 py-1 rounded-md border text-[12px] font-medium transition-colors"
          style={
            paramsOpen || placeholderCount > 0
              ? {
                  backgroundColor: paramsOpen ? 'var(--accent-soft)' : 'var(--bg-panel)',
                  borderColor: paramsOpen ? 'var(--accent)' : 'var(--border-strong)',
                  color: paramsOpen ? 'var(--accent)' : 'var(--text-primary)',
                }
              : {
                  backgroundColor: 'var(--bg-panel)',
                  borderColor: 'var(--border-subtle)',
                  color: 'var(--text-secondary)',
                }
          }
        >
          <SlidersHorizontal className="w-3.5 h-3.5" />
          <span>{t('params')}</span>
          {placeholderCount > 0 && (
            <span
              className="px-1.5 py-0.2 rounded-full text-[10px] font-mono-code font-bold text-white"
              style={{ backgroundColor: 'var(--accent)' }}
            >
              {placeholderCount}
            </span>
          )}
        </button>
      </div>

      {/* Right: Interactive Transaction Controls */}
      <div className="flex items-center">{txBarSlot}</div>
    </div>
  );
};
