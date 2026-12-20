import React, { useMemo, useState } from 'react';
import {
  Braces,
  Check,
  ChevronDown,
  ChevronRight,
  ChevronsDownUp,
  ChevronsUpDown,
  Copy,
  CornerDownLeft,
  FileText,
  Search,
  X,
} from 'lucide-react';
import { useI18n } from '../../i18n';

interface CellInspectorProps {
  columnName: string;
  columnType: string;
  value: unknown;
  onClose: () => void;
  onInsertJsonPath: (expr: string) => void;
}

function tryParseJsonValue(val: unknown): { isJson: boolean; parsed: unknown } {
  if (val !== null && typeof val === 'object') {
    return { isJson: true, parsed: val };
  }
  if (typeof val === 'string') {
    const t = val.trim();
    if ((t.startsWith('{') && t.endsWith('}')) || (t.startsWith('[') && t.endsWith(']'))) {
      try {
        return { isJson: true, parsed: JSON.parse(t) };
      } catch {
        return { isJson: false, parsed: val };
      }
    }
  }
  return { isJson: false, parsed: val };
}

function subtreeMatches(keyName: string | undefined, value: unknown, q: string): boolean {
  if (!q) return true;
  if (keyName && keyName.toLowerCase().includes(q)) return true;
  if (value === null || value === undefined) return 'null'.includes(q);
  if (typeof value !== 'object') return String(value).toLowerCase().includes(q);
  if (Array.isArray(value)) {
    return value.some((v, idx) => subtreeMatches(`[${idx}]`, v, q));
  }
  return Object.entries(value as Record<string, unknown>).some(([k, v]) => subtreeMatches(k, v, q));
}

interface JsonNodeProps {
  keyName?: string;
  value: unknown;
  path: string;
  columnName: string;
  depth: number;
  searchQuery: string;
  expandSignal: { version: number; expand: boolean };
  onInsertPath: (expr: string) => void;
}

const JsonTreeNode: React.FC<JsonNodeProps> = ({
  keyName,
  value,
  path,
  columnName,
  depth,
  searchQuery,
  expandSignal,
  onInsertPath,
}) => {
  const { t } = useI18n();
  const [open, setOpen] = useState(depth < 2);

  React.useEffect(() => {
    if (expandSignal.version > 0) {
      setOpen(expandSignal.expand);
    }
  }, [expandSignal]);

  const isObj = value !== null && typeof value === 'object';
  const isArr = Array.isArray(value);
  const q = searchQuery.trim().toLowerCase();

  if (q && !subtreeMatches(keyName, value, q)) {
    return null;
  }

  const effectiveOpen = q ? true : open;
  const entries = isObj
    ? isArr
      ? (value as unknown[]).map((v, i) => [String(i), v] as const)
      : Object.entries(value as Record<string, unknown>)
    : [];

  const sqlExpr =
    path === '$'
      ? columnName
      : typeof value === 'string'
        ? `${columnName}->>'${path}'`
        : `${columnName}->'${path}'`;

  const isSelfMatch = Boolean(
    q &&
      ((keyName && keyName.toLowerCase().includes(q)) ||
        (!isObj && String(value ?? 'null').toLowerCase().includes(q))),
  );

  const renderPrimitive = (v: unknown) => {
    if (v === null) return <span className="italic" style={{ color: 'var(--text-muted)' }}>null</span>;
    if (typeof v === 'boolean') return <span style={{ color: 'var(--rose)' }}>{String(v)}</span>;
    if (typeof v === 'number') return <span style={{ color: 'var(--amber)' }}>{String(v)}</span>;
    return <span style={{ color: 'var(--emerald)' }}>"{String(v)}"</span>;
  };

  return (
    <div className="font-mono-code text-[12px] leading-relaxed">
      <div
        className="group flex items-center gap-1 py-0.5 px-1 rounded hover:bg-[var(--bg-hover)]"
        style={isSelfMatch ? { backgroundColor: 'var(--amber-soft)' } : undefined}
      >
        {isObj ? (
          <button
            type="button"
            onClick={() => setOpen((o) => !o)}
            aria-label={path}
            aria-expanded={effectiveOpen}
            className="p-0.5 shrink-0"
            style={{ color: 'var(--text-muted)' }}
          >
            {effectiveOpen ? <ChevronDown className="w-3 h-3" /> : <ChevronRight className="w-3 h-3" />}
          </button>
        ) : (
          <span className="w-4 shrink-0" />
        )}

        {keyName !== undefined && (
          <span className="min-w-0 break-all" style={{ color: 'var(--accent-text)' }}>
            {keyName}
            <span style={{ color: 'var(--text-muted)' }}>: </span>
          </span>
        )}

        {isObj ? (
          <span style={{ color: 'var(--text-muted)' }}>
            {isArr ? `Array(${entries.length})` : `Object{${entries.length}}`}
          </span>
        ) : (
          <span className="break-all">{renderPrimitive(value)}</span>
        )}

        {path !== '$' && (
          <button
            type="button"
            title={`${t('insertJsonPath')}: ${sqlExpr}`}
            onClick={() => onInsertPath(sqlExpr)}
            className="insert-path ml-auto opacity-0 group-hover:opacity-100 focus-visible:opacity-100 flex items-center gap-1 px-1.5 py-0.5 rounded text-[10px] transition-opacity shrink-0"
            style={{ backgroundColor: 'var(--accent-soft)', color: 'var(--accent-text)' }}
          >
            <CornerDownLeft className="w-2.5 h-2.5" />
            <span className="truncate max-w-24">{path}</span>
          </button>
        )}
      </div>

      {isObj && effectiveOpen && (
        <div className="ml-4 pl-2 border-l" style={{ borderColor: 'var(--border-subtle)' }}>
          {entries.map(([k, v]) => {
            const nextPath = isArr
              ? `${path}[${k}]`
              : /^[A-Za-z_][A-Za-z0-9_]*$/.test(k)
                ? `${path}.${k}`
                : `${path}."${k.replace(/"/g, '\\"')}"`;
            return (
              <JsonTreeNode
                key={k}
                keyName={isArr ? `[${k}]` : k}
                value={v}
                path={nextPath}
                columnName={columnName}
                depth={depth + 1}
                searchQuery={searchQuery}
                expandSignal={expandSignal}
                onInsertPath={onInsertPath}
              />
            );
          })}
        </div>
      )}
    </div>
  );
};

export const CellInspector: React.FC<CellInspectorProps> = ({
  columnName,
  columnType,
  value,
  onClose,
  onInsertJsonPath,
}) => {
  const { t } = useI18n();
  const { isJson, parsed } = useMemo(() => tryParseJsonValue(value), [value]);
  const [mode, setMode] = useState<'tree' | 'raw'>(isJson ? 'tree' : 'raw');
  const [copied, setCopied] = useState(false);
  const [jsonSearch, setJsonSearch] = useState('');
  const [expandSignal, setExpandSignal] = useState({ version: 0, expand: true });

  React.useEffect(() => {
    setMode(isJson ? 'tree' : 'raw');
    setJsonSearch('');
    setCopied(false);
  }, [isJson, columnName, value]);

  const prettyText = useMemo(() => {
    if (value === null || value === undefined) return 'NULL';
    if (isJson) return JSON.stringify(parsed, null, 2);
    return String(value);
  }, [value, isJson, parsed]);

  const copyText = () => {
    void navigator.clipboard.writeText(prettyText);
    setCopied(true);
    window.setTimeout(() => setCopied(false), 1500);
  };

  return (
    <div
      className="cell-inspector w-80 lg:w-96 max-w-full shrink-0 border-l flex flex-col min-h-0"
      style={{ backgroundColor: 'var(--bg-surface)', borderColor: 'var(--border-subtle)' }}
    >
      <div
        className="flex items-center justify-between px-3 py-2 border-b shrink-0"
        style={{ borderColor: 'var(--border-subtle)' }}
      >
        <div className="min-w-0">
          <div className="text-[12px] font-semibold font-mono-code truncate" style={{ color: 'var(--text-primary)' }}>
            {columnName}
          </div>
          <div className="text-[10px] font-mono-code" style={{ color: 'var(--text-muted)' }}>
            {columnType}
          </div>
        </div>
        <div className="flex items-center gap-1 shrink-0">
          {isJson && (
            <div
              className="flex items-center rounded border p-0.5 text-[10px]"
              style={{ borderColor: 'var(--border-subtle)', backgroundColor: 'var(--bg-panel)' }}
            >
              <button
                type="button"
                aria-pressed={mode === 'tree'}
                onClick={() => setMode('tree')}
                className="flex items-center gap-1 px-1.5 py-0.5 rounded"
                style={{
                  backgroundColor: mode === 'tree' ? 'var(--accent-soft)' : 'transparent',
                  color: mode === 'tree' ? 'var(--accent-text)' : 'var(--text-secondary)',
                }}
              >
                <Braces className="w-3 h-3" />
                <span>{t('jsonTree')}</span>
              </button>
              <button
                type="button"
                aria-pressed={mode === 'raw'}
                onClick={() => setMode('raw')}
                className="flex items-center gap-1 px-1.5 py-0.5 rounded"
                style={{
                  backgroundColor: mode === 'raw' ? 'var(--accent-soft)' : 'transparent',
                  color: mode === 'raw' ? 'var(--accent-text)' : 'var(--text-secondary)',
                }}
              >
                <FileText className="w-3 h-3" />
                <span>{t('rawText')}</span>
              </button>
            </div>
          )}
          <button
            type="button"
            onClick={copyText}
            title={t('copy')}
            className="p-1 rounded hover:bg-[var(--bg-hover)]"
            style={{ color: copied ? 'var(--emerald)' : 'var(--text-secondary)' }}
          >
            {copied ? <Check className="w-3.5 h-3.5" /> : <Copy className="w-3.5 h-3.5" />}
          </button>
          <button
            type="button"
            onClick={onClose}
            title={t('close')}
            className="p-1 rounded hover:bg-[var(--bg-hover)]"
            style={{ color: 'var(--text-secondary)' }}
          >
            <X className="w-3.5 h-3.5" />
          </button>
        </div>
      </div>

      {isJson && mode === 'tree' && (
        <div
          className="px-2.5 py-1.5 border-b flex items-center gap-1 shrink-0"
          style={{ borderColor: 'var(--border-subtle)', backgroundColor: 'var(--bg-panel)' }}
        >
          <div
            className="search-box flex-1 min-w-0"
            style={{ backgroundColor: 'var(--bg-input)', borderColor: 'var(--border-subtle)' }}
          >
            <Search className="w-3 h-3 shrink-0" style={{ color: 'var(--text-muted)' }} />
            <input
              type="text"
              value={jsonSearch}
              onChange={(e) => setJsonSearch(e.target.value)}
              placeholder={t('searchJson')}
              className="w-full bg-transparent text-[11px] outline-none"
              style={{ color: 'var(--text-primary)' }}
            />
            {jsonSearch && (
              <button type="button" aria-label={t('clearFilter')} onClick={() => setJsonSearch('')} style={{ color: 'var(--text-muted)' }}>
                <X className="w-3 h-3" />
              </button>
            )}
          </div>
          <button
            type="button"
            title={t('expandAll')}
            onClick={() => setExpandSignal((s) => ({ version: s.version + 1, expand: true }))}
            className="p-1 rounded hover:bg-[var(--bg-hover)]"
            style={{ color: 'var(--text-secondary)' }}
          >
            <ChevronsUpDown className="w-3.5 h-3.5" />
          </button>
          <button
            type="button"
            title={t('collapseAll')}
            onClick={() => setExpandSignal((s) => ({ version: s.version + 1, expand: false }))}
            className="p-1 rounded hover:bg-[var(--bg-hover)]"
            style={{ color: 'var(--text-secondary)' }}
          >
            <ChevronsDownUp className="w-3.5 h-3.5" />
          </button>
        </div>
      )}

      <div className="flex-1 overflow-auto p-3">
        {isJson && mode === 'tree' ? (
          jsonSearch.trim() && !subtreeMatches(undefined, parsed, jsonSearch.trim().toLowerCase()) ? (
            <p className="py-3 text-center text-xs text-[var(--text-muted)]">{t('noMatches')}</p>
          ) : <JsonTreeNode
            value={parsed}
            path="$"
            columnName={columnName}
            depth={0}
            searchQuery={jsonSearch}
            expandSignal={expandSignal}
            onInsertPath={onInsertJsonPath}
          />
        ) : (
          <pre
            className="m-0 text-[12px] font-mono-code whitespace-pre-wrap break-all select-text leading-relaxed"
            style={{ color: 'var(--text-primary)' }}
          >
            {prettyText}
          </pre>
        )}
      </div>
    </div>
  );
};
