import React, { useState } from 'react';
import { FileCode, Plus, X } from 'lucide-react';
import type { SqlTab } from '../../api/types';
import { useI18n } from '../../i18n';

interface EditorTabsProps {
  tabs: SqlTab[];
  activeTabId: string;
  onSelectTab: (id: string) => void;
  onAddTab: () => void;
  onCloseTab: (id: string) => void;
  onRenameTab: (id: string, title: string) => void;
}

export const EditorTabs: React.FC<EditorTabsProps> = ({
  tabs,
  activeTabId,
  onSelectTab,
  onAddTab,
  onCloseTab,
  onRenameTab,
}) => {
  const { t } = useI18n();
  const [editingId, setEditingId] = useState<string | null>(null);
  const [draftTitle, setDraftTitle] = useState('');

  const commitRename = () => {
    if (editingId && draftTitle.trim()) {
      onRenameTab(editingId, draftTitle.trim());
    }
    setEditingId(null);
  };

  return (
    <div
      className="h-9 shrink-0 flex items-center gap-0.5 px-2 border-b overflow-x-auto select-none"
      style={{
        backgroundColor: 'var(--bg-panel)',
        borderColor: 'var(--border-subtle)',
      }}
    >
      {tabs.map((tab) => {
        const active = tab.id === activeTabId;
        const isEditing = editingId === tab.id;
        return (
          <div
            key={tab.id}
            onClick={() => onSelectTab(tab.id)}
            onDoubleClick={() => {
              setEditingId(tab.id);
              setDraftTitle(tab.title);
            }}
            className="group flex items-center gap-1.5 h-7 px-2.5 rounded-t-md text-[12px] cursor-pointer border-t border-x transition-colors shrink-0 max-w-[180px]"
            style={
              active
                ? {
                    backgroundColor: 'var(--editor-bg)',
                    borderColor: 'var(--border-subtle)',
                    color: 'var(--text-primary)',
                    fontWeight: 500,
                  }
                : {
                    backgroundColor: 'transparent',
                    borderColor: 'transparent',
                    color: 'var(--text-secondary)',
                  }
            }
          >
            <FileCode
              className="w-3.5 h-3.5 shrink-0"
              style={{ color: active ? 'var(--accent)' : 'var(--text-muted)' }}
            />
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
              <span className="truncate">{tab.title}</span>
            )}
            <button
              type="button"
              onClick={(e) => {
                e.stopPropagation();
                onCloseTab(tab.id);
              }}
              className="p-0.5 rounded opacity-60 hover:opacity-100 hover:bg-[var(--bg-hover)]"
              style={{ color: 'var(--text-muted)' }}
            >
              <X className="w-3 h-3" />
            </button>
          </div>
        );
      })}
      <button
        type="button"
        onClick={onAddTab}
        title={t('newTab')}
        className="p-1.5 rounded-md transition-colors hover:bg-[var(--bg-hover)] shrink-0 ml-1"
        style={{ color: 'var(--text-secondary)' }}
      >
        <Plus className="w-3.5 h-3.5" />
      </button>
    </div>
  );
};
