import React, { useState } from 'react';
import { Bookmark, FileCode2, Plus, Trash2 } from 'lucide-react';
import type { SqlSnippet } from '../../api/types';
import { useI18n } from '../../i18n';
import { BUILTIN_TEMPLATES } from '../../utils/templates';

interface SnippetsPanelProps {
  snippets: SqlSnippet[];
  currentSql: string;
  onLoadSql: (sql: string, title?: string) => void;
  onAddSnippet: (name: string, sql: string) => void;
  onDeleteSnippet: (id: string) => void;
}

export const SnippetsPanel: React.FC<SnippetsPanelProps> = ({
  snippets,
  currentSql,
  onLoadSql,
  onAddSnippet,
  onDeleteSnippet,
}) => {
  const { t } = useI18n();
  const [creating, setCreating] = useState(false);
  const [name, setName] = useState('');

  const handleSaveCurrent = (e: React.FormEvent) => {
    e.preventDefault();
    if (!currentSql.trim()) return;
    onAddSnippet(name.trim() || 'Saved Query', currentSql);
    setName('');
    setCreating(false);
  };

  return (
    <div className="flex flex-col h-full min-h-0">
      <div className="p-2 border-b shrink-0" style={{ borderColor: 'var(--border-subtle)' }}>
        {creating ? (
          <form onSubmit={handleSaveCurrent} className="flex flex-col gap-1.5">
            <input
              type="text"
              autoFocus
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder={t('snippetName')}
              className="w-full px-2.5 py-1 rounded border text-[12px] outline-none focus:border-[var(--focus)]"
              style={{
                backgroundColor: 'var(--bg-input)',
                borderColor: 'var(--border-strong)',
                color: 'var(--text-primary)',
              }}
            />
            <div className="flex justify-end gap-1.5">
              <button
                type="button"
                onClick={() => setCreating(false)}
                className="px-2 py-1 rounded text-[11px] hover:bg-[var(--bg-hover)]"
                style={{ color: 'var(--text-secondary)' }}
              >
                {t('cancel')}
              </button>
              <button
                type="submit"
                className="primary px-2.5 py-1 rounded text-[11px] font-medium"
              >
                {t('save')}
              </button>
            </div>
          </form>
        ) : (
          <button
            type="button"
            disabled={!currentSql.trim()}
            onClick={() => setCreating(true)}
            className="w-full flex disabled:opacity-50 items-center justify-center gap-1.5 px-2.5 py-1.5 rounded-md border text-[12px] font-medium transition-colors hover:bg-[var(--bg-hover)]"
            style={{
              backgroundColor: 'var(--bg-panel)',
              borderColor: 'var(--border-subtle)',
              color: 'var(--text-primary)',
            }}
          >
            <Plus className="w-3.5 h-3.5" style={{ color: 'var(--accent-text)' }} />
            <span>{t('saveAsSnippet')}</span>
          </button>
        )}
      </div>

      <div className="flex-1 overflow-y-auto p-2 flex flex-col gap-3">
        {/* Custom snippets */}
        <div>
          <div className="px-1.5 pb-1 text-[10px] font-semibold uppercase tracking-wider" style={{ color: 'var(--text-muted)' }}>
            {t('customSnippets')} ({snippets.length})
          </div>
          {snippets.length === 0 ? (
            <div className="px-2 py-2 text-[11px]" style={{ color: 'var(--text-muted)' }}>
              {t('noCustomSnippets')}
            </div>
          ) : (
            <div className="flex flex-col gap-1.5">
              {snippets.map((s) => (
                <div
                  key={s.id}
                  onClick={() => onLoadSql(s.sql, s.name)}
                  className="group sidebar-item"
                >
                  <div className="flex items-center justify-between gap-1 mb-1">
                    <div className="flex items-center gap-1.5 min-w-0">
                      <Bookmark className="w-3.5 h-3.5 shrink-0" style={{ color: 'var(--amber)' }} />
                      <button type="button" title={s.name} className="truncate text-left text-[12px] font-medium" style={{ color: 'var(--text-primary)' }}>
                        {s.name}
                      </button>
                    </div>
                    <button
                      type="button"
                      onClick={(e) => {
                        e.stopPropagation();
                        onDeleteSnippet(s.id);
                      }}
                      title={t('deleteSnippet')}
                      className="sidebar-action opacity-0 group-hover:opacity-100 focus-visible:opacity-100 p-0.5 rounded hover:bg-[var(--rose-soft)]"
                      style={{ color: 'var(--rose)' }}
                    >
                      <Trash2 className="w-3 h-3" />
                    </button>
                  </div>
                  <pre className="m-0 text-[10px] font-mono-code line-clamp-2 break-all whitespace-pre-wrap" style={{ color: 'var(--text-muted)' }}>
                    {s.sql}
                  </pre>
                </div>
              ))}
            </div>
          )}
        </div>

        {/* Builtin templates */}
        <div>
          <div className="px-1.5 pb-1 text-[10px] font-semibold uppercase tracking-wider" style={{ color: 'var(--text-muted)' }}>
            {t('builtinTemplates')}
          </div>
          <div className="flex flex-col gap-1.5">
            {BUILTIN_TEMPLATES.map((tpl) => (
              <button
                type="button"
                title={tpl.name}
                key={tpl.id}
                onClick={() => onLoadSql(tpl.sql, tpl.name)}
                className="sidebar-item text-left"
              >
                <div className="flex items-center gap-1.5 mb-0.5">
                  <FileCode2 className="w-3.5 h-3.5 shrink-0" style={{ color: 'var(--accent-text)' }} />
                  <span className="text-[12px] font-medium truncate" style={{ color: 'var(--text-primary)' }}>
                    {tpl.name}
                  </span>
                </div>
                {tpl.description && (
                  <div className="text-[11px] leading-snug" style={{ color: 'var(--text-muted)' }}>
                    {tpl.description}
                  </div>
                )}
              </button>
            ))}
          </div>
        </div>
      </div>
    </div>
  );
};
