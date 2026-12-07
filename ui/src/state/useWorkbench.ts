import { useCallback, useEffect, useState } from 'react';
import type { QueryHistoryEntry, QueryParamItem, SqlSnippet, SqlTab } from '../api/types';
import { SAMPLE_QUICKSTART_SQL } from '../utils/templates';

const TABS_KEY = 'simpledb_studio_tabs_v1';
const ACTIVE_TAB_KEY = 'simpledb_studio_active_tab_v1';
const HISTORY_KEY = 'simpledb_studio_history_v1';
const SNIPPETS_KEY = 'simpledb_studio_snippets_v1';
const MAX_HISTORY = 200;

function makeId(prefix: string): string {
  return `${prefix}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 7)}`;
}

function createInitialTab(title = 'Query 1', sql = SAMPLE_QUICKSTART_SQL): SqlTab {
  return {
    id: makeId('tab'),
    title,
    sql,
    params: [],
    rawParamsMode: false,
    rawParamsJson: '[]',
  };
}

function loadJson<T>(key: string, fallback: T): T {
  try {
    const raw = localStorage.getItem(key);
    if (!raw) return fallback;
    return JSON.parse(raw) as T;
  } catch {
    return fallback;
  }
}

export function useWorkbench() {
  const [tabs, setTabs] = useState<SqlTab[]>(() => {
    const saved = loadJson<SqlTab[]>(TABS_KEY, []);
    return Array.isArray(saved) && saved.length > 0 ? saved : [createInitialTab()];
  });

  const [activeTabId, setActiveTabId] = useState<string>(() => {
    try {
      return localStorage.getItem(ACTIVE_TAB_KEY) || '';
    } catch {
      return '';
    }
  });

  const activeTab = tabs.find((t) => t.id === activeTabId) ?? tabs[0];

  const [history, setHistory] = useState<QueryHistoryEntry[]>(() =>
    loadJson<QueryHistoryEntry[]>(HISTORY_KEY, []),
  );

  const [snippets, setSnippets] = useState<SqlSnippet[]>(() =>
    loadJson<SqlSnippet[]>(SNIPPETS_KEY, []),
  );

  useEffect(() => {
    try {
      localStorage.setItem(TABS_KEY, JSON.stringify(tabs));
    } catch {
      // ignore
    }
  }, [tabs]);

  useEffect(() => {
    try {
      localStorage.setItem(ACTIVE_TAB_KEY, activeTab.id);
    } catch {
      // ignore
    }
  }, [activeTab.id]);

  useEffect(() => {
    try {
      localStorage.setItem(HISTORY_KEY, JSON.stringify(history));
    } catch {
      // ignore
    }
  }, [history]);

  useEffect(() => {
    try {
      localStorage.setItem(SNIPPETS_KEY, JSON.stringify(snippets));
    } catch {
      // ignore
    }
  }, [snippets]);

  const addTab = useCallback((initialSql = '', title?: string) => {
    let createdId = '';
    setTabs((prev) => {
      const tab = createInitialTab(title ?? `Query ${prev.length + 1}`, initialSql);
      createdId = tab.id;
      return [...prev, tab];
    });
    if (createdId) setActiveTabId(createdId);
    return createdId;
  }, []);

  const closeTab = useCallback(
    (id: string) => {
      setTabs((prev) => {
        if (prev.length <= 1) {
          const fresh = createInitialTab('Query 1', '');
          setActiveTabId(fresh.id);
          return [fresh];
        }
        const idx = prev.findIndex((t) => t.id === id);
        const next = prev.filter((t) => t.id !== id);
        if (activeTab.id === id) {
          const fallbackIdx = Math.max(0, Math.min(idx, next.length - 1));
          setActiveTabId(next[fallbackIdx].id);
        }
        return next;
      });
    },
    [activeTab.id],
  );

  const updateTab = useCallback((id: string, patch: Partial<SqlTab>) => {
    setTabs((prev) => prev.map((t) => (t.id === id ? { ...t, ...patch } : t)));
  }, []);

  const updateActiveSql = useCallback(
    (sql: string) => {
      updateTab(activeTab.id, { sql });
    },
    [activeTab.id, updateTab],
  );

  const updateActiveParams = useCallback(
    (params: QueryParamItem[]) => {
      updateTab(activeTab.id, { params });
    },
    [activeTab.id, updateTab],
  );

  const pushHistory = useCallback((entry: Omit<QueryHistoryEntry, 'id' | 'timestamp'>) => {
    setHistory((prev) => {
      const next: QueryHistoryEntry = {
        ...entry,
        id: makeId('hist'),
        timestamp: Date.now(),
      };
      // Preserve starred entries even when trimming
      const combined = [next, ...prev];
      if (combined.length <= MAX_HISTORY) return combined;
      const starred = combined.filter((h) => h.starred);
      const nonStarred = combined.filter((h) => !h.starred).slice(0, Math.max(20, MAX_HISTORY - starred.length));
      return [...starred, ...nonStarred].sort((a, b) => b.timestamp - a.timestamp);
    });
  }, []);

  const toggleStarHistory = useCallback((id: string) => {
    setHistory((prev) => prev.map((h) => (h.id === id ? { ...h, starred: !h.starred } : h)));
  }, []);

  const clearHistory = useCallback(() => {
    setHistory((prev) => prev.filter((h) => h.starred));
  }, []);

  const addSnippet = useCallback((name: string, sql: string, description?: string) => {
    const snip: SqlSnippet = {
      id: makeId('snip'),
      name: name.trim() || 'Untitled Snippet',
      description,
      sql,
    };
    setSnippets((prev) => [snip, ...prev]);
  }, []);

  const deleteSnippet = useCallback((id: string) => {
    setSnippets((prev) => prev.filter((s) => s.id !== id));
  }, []);

  return {
    tabs,
    activeTab,
    setActiveTabId,
    addTab,
    closeTab,
    updateTab,
    updateActiveSql,
    updateActiveParams,
    history,
    pushHistory,
    toggleStarHistory,
    clearHistory,
    snippets,
    addSnippet,
    deleteSnippet,
  };
}
