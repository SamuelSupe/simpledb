import React, { useEffect, useMemo, useRef, useState } from 'react';
import { useVirtualizer } from '@tanstack/react-virtual';
import {
  ArrowDown,
  ArrowUp,
  ArrowUpDown,
  Check,
  Copy,
  Download,
  Search,
  X,
} from 'lucide-react';
import type { ColumnMeta } from '../../api/types';
import { useI18n } from '../../i18n';
import {
  downloadTextFile,
  formatCellPlain,
  toCsv,
  toJson,
  toJsonl,
  toMarkdownTable,
  toSqlInsert,
  toTsv,
} from '../../utils/export';
import { CellInspector } from './CellInspector';

interface DataGridProps {
  columns: ColumnMeta[];
  rows: unknown[][];
  sql: string;
  onInsertJsonPath: (expr: string) => void;
}

function guessTableName(sql: string): string {
  const m = /\bFROM\s+`?([A-Za-z0-9_]+)`?/i.exec(sql);
  return m?.[1] ?? 'query_result';
}

function compareCells(a: unknown, b: unknown): number {
  if (a === b) return 0;
  if (a === null || a === undefined) return -1;
  if (b === null || b === undefined) return 1;
  if (typeof a === 'number' && typeof b === 'number') return a - b;
  const sa = formatCellPlain(a);
  const sb = formatCellPlain(b);
  const na = Number(sa);
  const nb = Number(sb);
  if (sa !== '' && sb !== '' && !Number.isNaN(na) && !Number.isNaN(nb)) {
    return na - nb;
  }
  return sa.localeCompare(sb);
}

export const DataGrid: React.FC<DataGridProps> = ({ columns, rows, sql, onInsertJsonPath }) => {
  const { t } = useI18n();
  const [filterText, setFilterText] = useState('');
  const [sortCol, setSortCol] = useState<number | null>(null);
  const [sortDir, setSortDir] = useState<'asc' | 'desc'>('asc');
  const [exportOpen, setExportOpen] = useState(false);
  const [toastMsg, setToastMsg] = useState<string | null>(null);
  const [inspected, setInspected] = useState<{ rowIdx: number; colIdx: number; value: unknown } | null>(null);
  const [customWidths, setCustomWidths] = useState<Record<number, number>>({});

  const scrollRef = useRef<HTMLDivElement>(null);
  const resizeStateRef = useRef<{ colIdx: number; startX: number; startWidth: number } | null>(null);

  // Reset per-grid transient state when columns signature changes
  const colSignature = columns.map((c) => `${c.name}:${c.type}`).join('|');
  useEffect(() => {
    setCustomWidths({});
    setSortCol(null);
    setInspected(null);
  }, [colSignature]);

  useEffect(() => {
    const onMove = (e: MouseEvent) => {
      const st = resizeStateRef.current;
      if (!st) return;
      const next = Math.max(72, Math.min(720, st.startWidth + (e.clientX - st.startX)));
      setCustomWidths((prev) => ({ ...prev, [st.colIdx]: next }));
    };
    const onUp = () => {
      if (!resizeStateRef.current) return;
      resizeStateRef.current = null;
      document.body.style.cursor = '';
      document.body.style.userSelect = '';
    };
    window.addEventListener('mousemove', onMove);
    window.addEventListener('mouseup', onUp);
    return () => {
      window.removeEventListener('mousemove', onMove);
      window.removeEventListener('mouseup', onUp);
    };
  }, []);

  const processedRows = useMemo(() => {
    let list = rows;
    const q = filterText.trim().toLowerCase();
    if (q) {
      list = rows.filter((row) =>
        row.some((cell) => formatCellPlain(cell).toLowerCase().includes(q)),
      );
    }
    if (sortCol !== null) {
      const col = sortCol;
      const mul = sortDir === 'asc' ? 1 : -1;
      list = [...list].sort((a, b) => compareCells(a[col], b[col]) * mul);
    }
    return list;
  }, [rows, filterText, sortCol, sortDir]);

  const rowVirtualizer = useVirtualizer({
    count: processedRows.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => 31,
    overscan: 16,
  });

  const autoWidths = useMemo(() => {
    return columns.map((col, idx) => {
      const upper = col.type.toUpperCase();
      if (upper.includes('JSON') || upper.includes('TEXT') || upper.includes('BLOB')) return 240;
      if (upper.includes('TIMESTAMP') || upper.includes('DATETIME')) return 195;
      if (upper.includes('INT') || upper.includes('BOOL')) return Math.max(96, col.name.length * 9 + 40);
      let maxSample = col.name.length + 6;
      const sampleCount = Math.min(rows.length, 30);
      for (let r = 0; r < sampleCount; r++) {
        const s = formatCellPlain(rows[r]?.[idx]);
        if (s.length > maxSample) maxSample = s.length;
      }
      return Math.min(280, Math.max(110, maxSample * 8 + 28));
    });
  }, [columns, rows]);

  const colWidths = useMemo(
    () => autoWidths.map((w, idx) => customWidths[idx] ?? w),
    [autoWidths, customWidths],
  );

  const totalWidth = useMemo(() => 52 + colWidths.reduce((a, b) => a + b, 0), [colWidths]);

  const showToast = (msg: string) => {
    setToastMsg(msg);
    window.setTimeout(() => setToastMsg((cur) => (cur === msg ? null : cur)), 1500);
  };

  const handleSort = (idx: number) => {
    if (sortCol !== idx) {
      setSortCol(idx);
      setSortDir('asc');
    } else if (sortDir === 'asc') {
      setSortDir('desc');
    } else {
      setSortCol(null);
    }
  };

  const startResize = (idx: number, e: React.MouseEvent) => {
    e.stopPropagation();
    e.preventDefault();
    resizeStateRef.current = { colIdx: idx, startX: e.clientX, startWidth: colWidths[idx] };
    document.body.style.cursor = 'col-resize';
    document.body.style.userSelect = 'none';
  };

  const resetColWidth = (idx: number, e: React.MouseEvent) => {
    e.stopPropagation();
    setCustomWidths((prev) => {
      const next = { ...prev };
      delete next[idx];
      return next;
    });
  };

  const copyRowJson = (row: unknown[]) => {
    const obj: Record<string, unknown> = {};
    columns.forEach((c, i) => {
      obj[c.name] = row[i] ?? null;
    });
    void navigator.clipboard.writeText(JSON.stringify(obj, null, 2));
    showToast(t('copied'));
  };

  const tableName = guessTableName(sql);

  const renderCell = (val: unknown, colType: string) => {
    if (val === null || val === undefined) {
      return (
        <span
          className="px-1.5 py-0.5 rounded text-[10px] font-mono-code italic"
          style={{ backgroundColor: 'var(--bg-panel)', color: 'var(--text-muted)' }}
        >
          NULL
        </span>
      );
    }
    if (typeof val === 'boolean') {
      return (
        <span
          className="px-1.5 py-0.5 rounded text-[10px] font-mono-code font-semibold"
          style={{
            backgroundColor: val ? 'var(--emerald-soft)' : 'var(--rose-soft)',
            color: val ? 'var(--emerald)' : 'var(--rose)',
          }}
        >
          {String(val)}
        </span>
      );
    }
    if (typeof val === 'object') {
      return (
        <span className="font-mono-code text-[11px]" style={{ color: 'var(--violet)' }}>
          {JSON.stringify(val)}
        </span>
      );
    }
    if (typeof val === 'number') {
      return (
        <span className="font-mono-code text-[12px] block text-right w-full" style={{ color: 'var(--amber)' }}>
          {val}
        </span>
      );
    }
    const str = String(val);
    if (colType.toUpperCase().includes('JSON')) {
      return (
        <span className="font-mono-code text-[11px]" style={{ color: 'var(--violet)' }}>
          {str}
        </span>
      );
    }
    return <span className="font-mono-code text-[12px]">{str}</span>;
  };

  return (
    <div className="flex flex-col h-full min-h-0">
      {/* Mini Toolbar: Filter + Toast + Export */}
      <div
        className="flex items-center justify-between gap-2 px-2.5 py-1.5 border-b shrink-0"
        style={{ backgroundColor: 'var(--bg-surface)', borderColor: 'var(--border-subtle)' }}
      >
        <div className="flex items-center gap-2 min-w-0">
          <div
            className="flex items-center gap-1.5 px-2 py-1 rounded-md border w-64 max-w-full"
            style={{ backgroundColor: 'var(--bg-input)', borderColor: 'var(--border-subtle)' }}
          >
            <Search className="w-3.5 h-3.5 shrink-0" style={{ color: 'var(--text-muted)' }} />
            <input
              type="text"
              value={filterText}
              onChange={(e) => setFilterText(e.target.value)}
              placeholder={t('filterRows')}
              className="w-full bg-transparent text-[11px] outline-none"
              style={{ color: 'var(--text-primary)' }}
            />
            {filterText && (
              <button type="button" onClick={() => setFilterText('')} style={{ color: 'var(--text-muted)' }}>
                <X className="w-3 h-3" />
              </button>
            )}
          </div>
          {toastMsg && (
            <span
              className="flex items-center gap-1 px-2 py-0.5 rounded text-[11px] font-medium"
              style={{ backgroundColor: 'var(--emerald-soft)', color: 'var(--emerald)' }}
            >
              <Check className="w-3 h-3" />
              <span>{toastMsg}</span>
            </span>
          )}
        </div>

        <div className="flex items-center gap-2">
          {filterText && (
            <span className="text-[11px] font-mono-code" style={{ color: 'var(--text-muted)' }}>
              {processedRows.length} / {rows.length} {processedRows.length === 1 ? t('rowSingular') : t('rows')}
            </span>
          )}

          <div className="relative">
            <button
              type="button"
              onClick={() => setExportOpen((o) => !o)}
              className="flex items-center gap-1.5 px-2.5 py-1 rounded-md border text-[11px] font-medium hover:bg-[var(--bg-hover)]"
              style={{
                backgroundColor: 'var(--bg-panel)',
                borderColor: 'var(--border-subtle)',
                color: 'var(--text-primary)',
              }}
            >
              <Download className="w-3.5 h-3.5" style={{ color: 'var(--accent)' }} />
              <span>{t('export')}</span>
            </button>

            {exportOpen && (
              <div
                className="absolute right-0 top-full mt-1 w-52 rounded-lg border shadow-xl py-1 z-40"
                style={{ backgroundColor: 'var(--bg-elevated)', borderColor: 'var(--border-strong)' }}
                onMouseLeave={() => setExportOpen(false)}
              >
                <button
                  type="button"
                  onClick={() => {
                    downloadTextFile(`${tableName}.csv`, toCsv(columns, processedRows, true), 'text/csv;charset=utf-8');
                    setExportOpen(false);
                  }}
                  className="w-full px-3 py-1.5 text-left text-[12px] hover:bg-[var(--bg-hover)]"
                  style={{ color: 'var(--text-primary)' }}
                >
                  {t('exportCsv')}
                </button>
                <button
                  type="button"
                  onClick={() => {
                    downloadTextFile(`${tableName}.json`, toJson(columns, processedRows), 'application/json;charset=utf-8');
                    setExportOpen(false);
                  }}
                  className="w-full px-3 py-1.5 text-left text-[12px] hover:bg-[var(--bg-hover)]"
                  style={{ color: 'var(--text-primary)' }}
                >
                  {t('exportJson')}
                </button>
                <button
                  type="button"
                  onClick={() => {
                    downloadTextFile(`${tableName}.jsonl`, toJsonl(columns, processedRows), 'application/x-ndjson;charset=utf-8');
                    setExportOpen(false);
                  }}
                  className="w-full px-3 py-1.5 text-left text-[12px] hover:bg-[var(--bg-hover)]"
                  style={{ color: 'var(--text-primary)' }}
                >
                  {t('exportJsonl')}
                </button>
                <button
                  type="button"
                  onClick={() => {
                    downloadTextFile(`${tableName}.sql`, toSqlInsert(tableName, columns, processedRows), 'text/sql;charset=utf-8');
                    setExportOpen(false);
                  }}
                  className="w-full px-3 py-1.5 text-left text-[12px] hover:bg-[var(--bg-hover)]"
                  style={{ color: 'var(--text-primary)' }}
                >
                  {t('exportSql')}
                </button>
                <div className="my-1 border-t" style={{ borderColor: 'var(--border-subtle)' }} />
                <button
                  type="button"
                  onClick={() => {
                    void navigator.clipboard.writeText(toTsv(columns, processedRows));
                    setExportOpen(false);
                    showToast(t('copied'));
                  }}
                  className="w-full flex items-center gap-2 px-3 py-1.5 text-left text-[12px] hover:bg-[var(--bg-hover)]"
                  style={{ color: 'var(--text-primary)' }}
                >
                  <Copy className="w-3.5 h-3.5" style={{ color: 'var(--text-muted)' }} />
                  <span>{t('copyTsv')}</span>
                </button>
                <button
                  type="button"
                  onClick={() => {
                    void navigator.clipboard.writeText(toMarkdownTable(columns, processedRows));
                    setExportOpen(false);
                    showToast(t('copied'));
                  }}
                  className="w-full flex items-center gap-2 px-3 py-1.5 text-left text-[12px] hover:bg-[var(--bg-hover)]"
                  style={{ color: 'var(--text-primary)' }}
                >
                  <Copy className="w-3.5 h-3.5" style={{ color: 'var(--text-muted)' }} />
                  <span>{t('copyMarkdown')}</span>
                </button>
              </div>
            )}
          </div>
        </div>
      </div>

      {/* Virtualized Table + Optional Cell Inspector */}
      <div className="flex flex-1 min-h-0 overflow-hidden">
        <div ref={scrollRef} className="flex-1 overflow-auto relative">
          <div style={{ width: `${totalWidth}px`, minWidth: '100%' }}>
            {/* Sticky Resizable Header */}
            <div
              className="sticky top-0 z-10 flex items-stretch border-b select-none"
              style={{
                backgroundColor: 'var(--bg-panel)',
                borderColor: 'var(--border-strong)',
              }}
            >
              <div
                className="w-[52px] shrink-0 px-2 py-1.5 text-right font-mono-code text-[10px] border-r flex items-center justify-end"
                style={{ color: 'var(--text-muted)', borderColor: 'var(--border-subtle)' }}
              >
                #
              </div>
              {columns.map((col, idx) => {
                const isSorted = sortCol === idx;
                return (
                  <div
                    key={`${col.name}-${idx}`}
                    onClick={() => handleSort(idx)}
                    style={{
                      width: `${colWidths[idx]}px`,
                      borderColor: 'var(--border-subtle)',
                    }}
                    className="relative shrink-0 px-2.5 py-1.5 border-r cursor-pointer hover:bg-[var(--bg-hover)] flex items-center justify-between gap-1.5 transition-colors"
                  >
                    <div className="min-w-0">
                      <div className="font-mono-code text-[11px] font-semibold truncate" style={{ color: 'var(--text-primary)' }}>
                        {col.name}
                      </div>
                      <div className="font-mono-code text-[9px] uppercase truncate" style={{ color: 'var(--text-muted)' }}>
                        {col.type}
                      </div>
                    </div>
                    <span className="shrink-0 pr-1" style={{ color: isSorted ? 'var(--accent)' : 'var(--text-muted)' }}>
                      {isSorted ? (
                        sortDir === 'asc' ? (
                          <ArrowUp className="w-3 h-3" />
                        ) : (
                          <ArrowDown className="w-3 h-3" />
                        )
                      ) : (
                        <ArrowUpDown className="w-3 h-3 opacity-40" />
                      )}
                    </span>
                    {/* Column Resize Handle */}
                    <div
                      onMouseDown={(e) => startResize(idx, e)}
                      onDoubleClick={(e) => resetColWidth(idx, e)}
                      onClick={(e) => e.stopPropagation()}
                      className="absolute right-0 top-0 bottom-0 w-1.5 cursor-col-resize hover:bg-[var(--accent)] opacity-0 hover:opacity-60 transition-opacity"
                    />
                  </div>
                );
              })}
            </div>

            {/* Virtualized Rows */}
            {processedRows.length === 0 ? (
              <div className="py-10 text-center text-[12px]" style={{ color: 'var(--text-muted)' }}>
                {rows.length === 0 ? t('noRows') : t('noMatches')}
              </div>
            ) : (
              <div
                style={{
                  height: `${rowVirtualizer.getTotalSize()}px`,
                  position: 'relative',
                }}
              >
                {rowVirtualizer.getVirtualItems().map((vRow) => {
                  const row = processedRows[vRow.index];
                  const isEven = vRow.index % 2 === 1;
                  return (
                    <div
                      key={vRow.index}
                      style={{
                        position: 'absolute',
                        top: 0,
                        left: 0,
                        width: '100%',
                        height: `${vRow.size}px`,
                        transform: `translateY(${vRow.start}px)`,
                        backgroundColor: isEven ? 'var(--bg-panel)' : 'var(--bg-surface)',
                        borderColor: 'var(--border-subtle)',
                      }}
                      className="flex items-stretch border-b hover:bg-[var(--bg-hover)] transition-colors"
                    >
                      <button
                        type="button"
                        onClick={() => copyRowJson(row)}
                        title={t('clickCopyRow')}
                        className="w-[52px] shrink-0 px-2 flex items-center justify-end font-mono-code text-[10px] border-r select-none hover:text-[var(--accent)] cursor-pointer"
                        style={{ color: 'var(--text-muted)', borderColor: 'var(--border-subtle)' }}
                      >
                        {vRow.index + 1}
                      </button>
                      {columns.map((col, colIdx) => {
                        const cellVal = row[colIdx];
                        const isSelected =
                          inspected?.rowIdx === vRow.index && inspected?.colIdx === colIdx;
                        return (
                          <div
                            key={colIdx}
                            onClick={() => setInspected({ rowIdx: vRow.index, colIdx, value: cellVal })}
                            onDoubleClick={() => {
                              void navigator.clipboard.writeText(formatCellPlain(cellVal));
                              showToast(t('doubleClickCopied'));
                            }}
                            style={{
                              width: `${colWidths[colIdx]}px`,
                              borderColor: 'var(--border-subtle)',
                              backgroundColor: isSelected ? 'var(--accent-soft)' : undefined,
                            }}
                            className="shrink-0 px-2.5 flex items-center border-r truncate cursor-pointer"
                            title={formatCellPlain(cellVal)}
                          >
                            <div className="truncate w-full">{renderCell(cellVal, col.type)}</div>
                          </div>
                        );
                      })}
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        </div>

        {inspected && columns[inspected.colIdx] && (
          <CellInspector
            columnName={columns[inspected.colIdx].name}
            columnType={columns[inspected.colIdx].type}
            value={inspected.value}
            onClose={() => setInspected(null)}
            onInsertJsonPath={onInsertJsonPath}
          />
        )}
      </div>
    </div>
  );
};
