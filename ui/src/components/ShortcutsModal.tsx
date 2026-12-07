import React from 'react';
import { Keyboard, X } from 'lucide-react';
import { useI18n } from '../i18n';

interface ShortcutsModalProps {
  open: boolean;
  onClose: () => void;
}

export const ShortcutsModal: React.FC<ShortcutsModalProps> = ({ open, onClose }) => {
  const { t } = useI18n();
  if (!open) return null;

  const isMac = typeof navigator !== 'undefined' && /Mac|iPhone|iPad/.test(navigator.platform);
  const mod = isMac ? '⌘' : 'Ctrl';

  const items = [
    { keys: `${mod} + Enter`, label: t('shortcutRun') },
    { keys: `${mod} + Shift + Enter`, label: t('shortcutRunAll') },
    { keys: `${mod} + E`, label: t('shortcutExplain') },
    { keys: `Shift + Alt + F`, label: t('shortcutFormat') },
    { keys: `${mod} + F`, label: t('shortcutSearch') },
    { keys: `Ctrl + Space`, label: t('shortcutAutocomplete') },
  ];

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/55 backdrop-blur-[2px] p-4"
      onClick={onClose}
    >
      <div
        className="w-full max-w-md rounded-xl border shadow-2xl overflow-hidden"
        style={{
          backgroundColor: 'var(--bg-surface)',
          borderColor: 'var(--border-strong)',
        }}
        onClick={(e) => e.stopPropagation()}
      >
        <div
          className="flex items-center justify-between px-4 py-3 border-b"
          style={{ borderColor: 'var(--border-subtle)' }}
        >
          <div className="flex items-center gap-2 font-semibold text-[13px]" style={{ color: 'var(--text-primary)' }}>
            <Keyboard className="w-4 h-4" style={{ color: 'var(--accent)' }} />
            <span>{t('shortcuts')}</span>
          </div>
          <button
            type="button"
            onClick={onClose}
            className="p-1 rounded hover:bg-[var(--bg-hover)]"
            style={{ color: 'var(--text-secondary)' }}
          >
            <X className="w-4 h-4" />
          </button>
        </div>

        <div className="p-4 flex flex-col gap-2.5">
          {items.map((item) => (
            <div key={item.keys} className="flex items-center justify-between gap-4">
              <span className="text-[12px]" style={{ color: 'var(--text-secondary)' }}>
                {item.label}
              </span>
              <kbd
                className="px-2 py-0.5 rounded border text-[11px] font-mono-code font-medium shrink-0"
                style={{
                  backgroundColor: 'var(--bg-panel)',
                  borderColor: 'var(--border-strong)',
                  color: 'var(--text-primary)',
                }}
              >
                {item.keys}
              </kbd>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
};
