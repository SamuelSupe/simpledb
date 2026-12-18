import type { Lsn } from '../../api/types';
import React, { useState } from 'react';
import { Bookmark, Database, History } from 'lucide-react';
import type { QueryHistoryEntry, SchemaResponse, SqlSnippet } from '../../api/types';
import { useI18n } from '../../i18n';
import { SchemaTree } from './SchemaTree';
import { HistoryPanel } from './HistoryPanel';
import { SnippetsPanel } from './SnippetsPanel';

type SidebarTab = 'schema' | 'history' | 'snippets';

interface SidebarProps {
  schema: SchemaResponse | null;
  schemaLoading: boolean;
  schemaError: { message: string; isAuth: boolean } | null;
  asOfLsn?: Lsn;
  activeTxId?: string;
  history: QueryHistoryEntry[];
  snippets: SqlSnippet[];
  currentSql: string;
  onRefreshSchema: () => void;
  onInsertText: (text: string) => void;
  onPreviewTable: (tableName: string) => void;
  onLoadSampleSql: () => void;
  onOpenConnectionSettings: () => void;
  onLoadSql: (sql: string, title?: string) => void;
  onRunSql: (sql: string) => void;
  onToggleStarHistory: (id: string) => void;
  onClearHistory: () => void;
  onAddSnippet: (name: string, sql: string) => void;
  onDeleteSnippet: (id: string) => void;
}

export const Sidebar: React.FC<SidebarProps> = ({
  schema,
  schemaLoading,
  schemaError,
  asOfLsn,
  activeTxId,
  history,
  snippets,
  currentSql,
  onRefreshSchema,
  onInsertText,
  onPreviewTable,
  onLoadSampleSql,
  onOpenConnectionSettings,
  onLoadSql,
  onRunSql,
  onToggleStarHistory,
  onClearHistory,
  onAddSnippet,
  onDeleteSnippet,
}) => {
  const { t } = useI18n();
  const [tab, setTab] = useState<SidebarTab>('schema');

  const tabs: { id: SidebarTab; label: string; icon: React.ReactNode }[] = [
    { id: 'schema', label: t('tabSchema'), icon: <Database className="w-3.5 h-3.5" /> },
    { id: 'history', label: t('tabHistory'), icon: <History className="w-3.5 h-3.5" /> },
    { id: 'snippets', label: t('tabSnippets'), icon: <Bookmark className="w-3.5 h-3.5" /> },
  ];

  return (
    <aside
      className="h-full flex flex-col min-h-0 select-none"
      style={{ backgroundColor: 'var(--bg-surface)' }}
    >
      <div
        className="flex items-center border-b shrink-0 px-1.5 pt-1.5 gap-1"
        style={{ borderColor: 'var(--border-subtle)' }}
      >
        {tabs.map((item) => {
          const active = tab === item.id;
          return (
            <button
              key={item.id}
              type="button"
              onClick={() => setTab(item.id)}
              className="flex-1 flex items-center justify-center gap-1.5 px-2 py-1.5 rounded-t-md text-[12px] font-medium border-b-2 transition-colors"
              style={{
                borderBottomColor: active ? 'var(--accent)' : 'transparent',
                color: active ? 'var(--accent)' : 'var(--text-secondary)',
                backgroundColor: active ? 'var(--accent-soft)' : 'transparent',
              }}
            >
              {item.icon}
              <span>{item.label}</span>
            </button>
          );
        })}
      </div>

      <div className="flex-1 min-h-0 overflow-hidden">
        {tab === 'schema' && (
          <SchemaTree
            schema={schema}
            loading={schemaLoading}
            error={schemaError}
            asOfLsn={asOfLsn}
            activeTxId={activeTxId}
            onRefresh={onRefreshSchema}
            onInsertText={onInsertText}
            onPreviewTable={onPreviewTable}
            onLoadSampleSql={onLoadSampleSql}
            onOpenConnectionSettings={onOpenConnectionSettings}
          />
        )}
        {tab === 'history' && (
          <HistoryPanel
            history={history}
            onLoadSql={(sql) => onLoadSql(sql)}
            onRunSql={onRunSql}
            onToggleStar={onToggleStarHistory}
            onClearHistory={onClearHistory}
          />
        )}
        {tab === 'snippets' && (
          <SnippetsPanel
            snippets={snippets}
            currentSql={currentSql}
            onLoadSql={onLoadSql}
            onAddSnippet={onAddSnippet}
            onDeleteSnippet={onDeleteSnippet}
          />
        )}
      </div>
    </aside>
  );
};
