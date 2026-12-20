import React, { useLayoutEffect, useRef, useState } from 'react';
import { FileCode, Loader2, Plus, X } from 'lucide-react';
import type { SqlTab } from '../../api/types';
import { useI18n } from '../../i18n';

interface EditorTabsProps {
  tabs: SqlTab[];
  activeTabId: string;
  runningTabId: string | null;
  onSelectTab: (id: string) => void;
  onAddTab: () => void;
  onCloseTab: (id: string) => void;
  onRenameTab: (id: string, title: string) => void;
}

export const EditorTabs: React.FC<EditorTabsProps> = ({
  tabs,
  activeTabId,
  runningTabId,
  onSelectTab,
  onAddTab,
  onCloseTab,
  onRenameTab,
}) => {
  const { t } = useI18n();
  const [editingId, setEditingId] = useState<string | null>(null);
  const [draftTitle, setDraftTitle] = useState('');

  const activeTab = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => {
    activeTab.current?.scrollIntoView({ inline: 'nearest', block: 'nearest' });
  }, [activeTabId]);

  const commitRename = () => {
    if (editingId && draftTitle.trim()) {
      onRenameTab(editingId, draftTitle.trim());
    }
    setEditingId(null);
  };

  return (
    <div className="tab-strip">
      <div className="tab-scroll flex h-full min-w-0">
        {tabs.map((tab) => {
          const active = tab.id === activeTabId;
          const isEditing = editingId === tab.id;
          return (
            <div
              key={tab.id}
              ref={active ? activeTab : undefined}
              onClick={() => onSelectTab(tab.id)}
              onDoubleClick={() => {
                setEditingId(tab.id);
                setDraftTitle(tab.title);
              }}
              className="query-tab"
              data-active={active}
            >
              {tab.id === runningTabId
                ? <Loader2 size={16} aria-label={t('executing')} className="shrink-0 animate-spin" />
                : <FileCode size={16} className="shrink-0" />}
              {isEditing ? (
                <input
                  type="text"
                  autoFocus
                  value={draftTitle}
                  onChange={(e) => setDraftTitle(e.target.value)}
                  onBlur={commitRename}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter') commitRename();
                    if (e.key === 'Escape') setEditingId(null);
                  }}
                  onClick={(e) => e.stopPropagation()}
                  className="w-24 bg-transparent outline-none border-b text-[12px]"
                  style={{ borderColor: 'var(--accent)', color: 'var(--text-primary)' }}
                />
              ) : (
                <button type="button" className="truncate text-left" aria-pressed={active} title={tab.title}>
                  {tab.title}
                </button>
              )}
              <button
                type="button"
                onClick={(e) => {
                  e.stopPropagation();
                  onCloseTab(tab.id);
                }}
                title={`${t('close')} · ${tab.title}`}
                className="ml-auto p-1 rounded hover:bg-[var(--bg-hover)]"
                style={{ color: 'var(--text-muted)' }}
              >
                <X size={14} />
              </button>
            </div>
          );
        })}
      </div>
      <button
        type="button"
        onClick={onAddTab}
        title={t('newTab')}
        className="icon-tool mx-1 shrink-0"
      >
        <Plus className="w-3.5 h-3.5" />
      </button>
    </div>
  );
};
