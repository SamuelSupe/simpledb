import React, { useState } from 'react';
import { CheckCircle2, Play, Search, Star, Trash2, X, XCircle } from 'lucide-react';
import type { QueryHistoryEntry } from '../../api/types';
import { useI18n } from '../../i18n';

interface HistoryPanelProps {
  history: QueryHistoryEntry[];
  onLoadSql: (sql: string) => void;
  onRunSql: (sql: string) => void;
  onToggleStar: (id: string) => void;
  onClearHistory: () => void;
}

function formatTime(ts: number): string {
  const d = new Date(ts);
  return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
}

export const HistoryPanel: React.FC<HistoryPanelProps> = ({
  history,
  onLoadSql,
  onRunSql,
  onToggleStar,
  onClearHistory,
}) => {
  const { t } = useI18n();
  const [query, setQuery] = useState('');
  const [onlyStarred, setOnlyStarred] = useState(false);

  const filtered = history.filter((item) => {
    if (onlyStarred && !item.starred) return false;
    if (query.trim()) {
      const q = query.toLowerCase();
      return item.sql.toLowerCase().includes(q) || item.database.toLowerCase().includes(q);
    }
    return true;
  });

  return (
    <div className="flex flex-col h-full min-h-0">
      <div className="p-3 flex flex-col gap-2 border-b shrink-0" style={{ borderColor: 'var(--border-subtle)' }}>
        <div className="search-box">
          <Search size={15} className="shrink-0" />
          <input
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder={t('filterHistory')}
            className="w-full bg-transparent text-[12px] outline-none"
            style={{ color: 'var(--text-primary)' }}
          />
          {query && (
            <button type="button" aria-label={t('clearFilter')} onClick={() => setQuery('')} style={{ color: 'var(--text-muted)' }}>
              <X className="w-3 h-3" />
            </button>
          )}
        </div>
        <div className="flex flex-wrap items-center justify-between text-[11px] px-0.5">
          <button
            type="button"
            aria-pressed={onlyStarred}
            onClick={() => setOnlyStarred((v) => !v)}
            className="flex items-center gap-1 px-1.5 py-0.5 rounded transition-colors"
            style={{
              backgroundColor: onlyStarred ? 'var(--amber-soft)' : 'transparent',
              color: onlyStarred ? 'var(--amber)' : 'var(--text-muted)',
            }}
          >
            <Star className="w-3 h-3" fill={onlyStarred ? 'currentColor' : 'none'} />
            <span>{t('onlyStarred')}</span>
          </button>
          {history.length > 0 && (
            <button
              type="button"
              onClick={onClearHistory}
              className="flex items-center gap-1 px-1.5 py-0.5 rounded hover:bg-[var(--rose-soft)]"
              style={{ color: 'var(--text-muted)' }}
            >
              <Trash2 className="w-3 h-3" />
              <span>{t('clearHistory')}</span>
            </button>
          )}
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-2 flex flex-col gap-1.5">
        {filtered.length === 0 ? (
          <div className="text-center py-8 text-[12px]" style={{ color: 'var(--text-muted)' }}>
            {query.trim() || onlyStarred ? t('noMatches') : t('noHistory')}
          </div>
        ) : (
          filtered.map((item) => (
            <div
              key={item.id}
              onClick={() => onLoadSql(item.sql)}
              className="group sidebar-item"
            >
              <div className="flex items-center justify-between gap-1 mb-1">
                <div className="flex min-w-0 flex-wrap items-center gap-x-1.5 gap-y-0.5 text-[10px]">
                  {item.ok ? (
                    <CheckCircle2 className="w-3.5 h-3.5 shrink-0" style={{ color: 'var(--emerald)' }} />
                  ) : (
                    <XCircle className="w-3.5 h-3.5 shrink-0" style={{ color: 'var(--rose)' }} />
                  )}
                  <span className="font-mono-code" style={{ color: 'var(--text-muted)' }}>
                    {formatTime(item.timestamp)}
                  </span>
                  <span className="font-mono-code" style={{ color: 'var(--text-secondary)' }}>
                    {item.executionMs.toFixed(1)}ms
                  </span>
                  {item.lsn !== undefined && (
                    <span className="font-mono-code truncate" title={`LSN ${item.lsn}`} style={{ color: 'var(--text-muted)' }}>
                      LSN {item.lsn}
                    </span>
                  )}
                </div>
                <div className="flex items-center gap-0.5">
                  <button
                    type="button"
                    title={t('run')}
                    onClick={(e) => {
                      e.stopPropagation();
                      onRunSql(item.sql);
                    }}
                    className="sidebar-action opacity-0 group-hover:opacity-100 focus-visible:opacity-100 p-1 rounded hover:bg-[var(--accent-soft)]"
                    style={{ color: 'var(--emerald)' }}
                  >
                    <Play className="w-3 h-3" />
                  </button>
                  <button
                    type="button"
                    onClick={(e) => {
                      e.stopPropagation();
                      onToggleStar(item.id);
                    }}
                    title={t('starHistory')}
                    aria-pressed={!!item.starred}
                    className="p-1 rounded hover:bg-[var(--bg-hover)]"
                    style={{ color: item.starred ? 'var(--amber)' : 'var(--text-muted)' }}
                  >
                    <Star className="w-3 h-3" fill={item.starred ? 'currentColor' : 'none'} />
                  </button>
                </div>
              </div>
              <button
                type="button"
                title={t('loadIntoEditor')}
                className="w-full text-left text-[11px] font-mono-code whitespace-pre-wrap line-clamp-3 break-all"
                style={{ color: 'var(--text-primary)' }}
              >
                {item.sql}
              </button>
              {item.errorMessage && (
                <div className="mt-1 text-[10px] truncate" style={{ color: 'var(--rose)' }}>
                  {item.errorMessage}
                </div>
              )}
            </div>
          ))
        )}
      </div>
    </div>
  );
};
