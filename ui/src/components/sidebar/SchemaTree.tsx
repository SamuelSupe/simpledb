import type { Lsn } from '../../api/types';
import React, { useState } from 'react';
import {
  Check,
  ChevronDown,
  ChevronRight,
  Code2,
  Columns3,
  Copy,
  Eye,
  KeyRound,
  Link2,
  ListTree,
  Play,
  RefreshCw,
  Search,
  ShieldAlert,
  Sparkles,
  Table2,
  X,
  Zap,
} from 'lucide-react';
import type { SchemaResponse, TableSchemaSummary, ViewSchemaSummary } from '../../api/types';
import { useI18n } from '../../i18n';

interface SchemaTreeProps {
  schema: SchemaResponse | null;
  loading: boolean;
  error: { message: string; isAuth: boolean } | null;
  asOfLsn?: Lsn;
  activeTxId?: string;
  onRefresh: () => void;
  onInsertText: (text: string) => void;
  onPreviewTable: (name: string) => void;
  onLoadSampleSql: () => void;
  onOpenConnectionSettings: () => void;
}

export const SchemaTree: React.FC<SchemaTreeProps> = ({
  schema,
  loading,
  error,
  asOfLsn,
  activeTxId,
  onRefresh,
  onInsertText,
  onPreviewTable,
  onLoadSampleSql,
  onOpenConnectionSettings,
}) => {
  const { t } = useI18n();
  const [filter, setFilter] = useState('');
  const [expanded, setExpanded] = useState<Record<string, boolean>>({});
  const [ddlModal, setDdlModal] = useState<{ title: string; ddl: string } | null>(null);
  const [copiedDdl, setCopiedDdl] = useState(false);

  const toggle = (key: string) => {
    setExpanded((prev) => ({ ...prev, [key]: !prev[key] }));
  };

  const q = filter.trim().toLowerCase();

  const tables = (schema?.tables ?? []).filter((tbl) => {
    if (!q) return true;
    return (
      tbl.name.toLowerCase().includes(q) ||
      tbl.columns.some((c) => c.name.toLowerCase().includes(q)) ||
      tbl.indexes.some((i) => i.name.toLowerCase().includes(q))
    );
  });

  const views = (schema?.views ?? []).filter((v) => {
    if (!q) return true;
    return v.name.toLowerCase().includes(q) || v.columns.some((c) => c.toLowerCase().includes(q));
  });

  const triggers = (schema?.triggers ?? []).filter((tr) => {
    if (!q) return true;
    return tr.name.toLowerCase().includes(q) || tr.table_name.toLowerCase().includes(q);
  });

  const copyDdl = () => {
    if (!ddlModal) return;
    void navigator.clipboard.writeText(ddlModal.ddl);
    setCopiedDdl(true);
    window.setTimeout(() => setCopiedDdl(false), 1500);
  };

  const renderTable = (tbl: TableSchemaSummary) => {
    const isOpen = Boolean(expanded[`tbl:${tbl.name}`]) || Boolean(q);
    const tblTriggers = triggers.filter((tr) => tr.table_name.toLowerCase() === tbl.name.toLowerCase());

    return (
      <div key={tbl.name} className="select-none">
        <div
          onClick={() => toggle(`tbl:${tbl.name}`)}
          className="group flex items-center gap-1.5 px-2 py-1.5 rounded-md cursor-pointer transition-colors hover:bg-[var(--bg-hover)]"
        >
          {isOpen ? (
            <ChevronDown className="w-3.5 h-3.5 shrink-0" style={{ color: 'var(--text-muted)' }} />
          ) : (
            <ChevronRight className="w-3.5 h-3.5 shrink-0" style={{ color: 'var(--text-muted)' }} />
          )}
          <Table2 className="w-3.5 h-3.5 shrink-0" style={{ color: 'var(--accent)' }} />
          <span
            className="flex-1 truncate font-mono-code text-[12px] font-medium"
            style={{ color: 'var(--text-primary)' }}
            title={tbl.name}
          >
            {tbl.name}
          </span>
          <span
            className="text-[10px] font-mono-code group-hover:hidden"
            style={{ color: 'var(--text-muted)' }}
            title={`${tbl.columns.length} ${t('columns')}`}
          >
            {tbl.columns.length}c
          </span>
          <div className="hidden group-hover:flex items-center gap-0.5">
            <button
              type="button"
              title={t('previewRows')}
              onClick={(e) => {
                e.stopPropagation();
                onPreviewTable(tbl.name);
              }}
              className="p-1 rounded hover:bg-[var(--accent-soft)]"
              style={{ color: 'var(--emerald)' }}
            >
              <Play className="w-3 h-3" />
            </button>
            <button
              type="button"
              title={t('viewDdl')}
              onClick={(e) => {
                e.stopPropagation();
                setDdlModal({ title: `TABLE ${tbl.name}`, ddl: tbl.ddl });
              }}
              className="p-1 rounded hover:bg-[var(--accent-soft)]"
              style={{ color: 'var(--accent)' }}
            >
              <Code2 className="w-3 h-3" />
            </button>
            <button
              type="button"
              title={t('insertName')}
              onClick={(e) => {
                e.stopPropagation();
                onInsertText(`\`${tbl.name}\``);
              }}
              className="p-1 rounded hover:bg-[var(--accent-soft)] text-[11px] font-bold leading-none"
              style={{ color: 'var(--text-secondary)' }}
            >
              +
            </button>
          </div>
        </div>

        {isOpen && (
          <div className="ml-4 pl-2 border-l my-0.5 flex flex-col gap-0.5" style={{ borderColor: 'var(--border-subtle)' }}>
            {/* Columns */}
            {tbl.columns.map((col) => (
              <div
                key={col.name}
                onClick={() => onInsertText(col.name)}
                title={`${col.name} ${col.data_type}${col.nullable ? '' : ' NOT NULL'}${col.default_expr ? ` DEFAULT ${col.default_expr}` : ''}`}
                className="flex items-center justify-between gap-2 px-2 py-1 rounded cursor-pointer hover:bg-[var(--bg-hover)] text-[11px]"
              >
                <div className="flex items-center gap-1.5 min-w-0">
                  {col.primary_key ? (
                    <KeyRound className="w-3 h-3 shrink-0" style={{ color: 'var(--amber)' }} />
                  ) : (
                    <Columns3 className="w-3 h-3 shrink-0" style={{ color: 'var(--text-muted)' }} />
                  )}
                  <span className="truncate font-mono-code" style={{ color: 'var(--text-primary)' }}>
                    {col.name}
                  </span>
                  {col.auto_increment && (
                    <span className="px-1 rounded text-[9px] font-semibold" style={{ backgroundColor: 'var(--accent-soft)', color: 'var(--accent)' }}>
                      AI
                    </span>
                  )}
                  {col.generated_expr && (
                    <span className="px-1 rounded text-[9px] font-semibold" style={{ backgroundColor: 'var(--violet-soft)', color: 'var(--violet)' }}>
                      GEN
                    </span>
                  )}
                </div>
                <span className="shrink-0 font-mono-code text-[10px]" style={{ color: 'var(--text-muted)' }}>
                  {col.data_type}
                  {col.nullable ? '?' : ''}
                </span>
              </div>
            ))}

            {/* Indexes */}
            {tbl.indexes.length > 0 && (
              <div className="mt-1 pt-1 border-t" style={{ borderColor: 'var(--border-subtle)' }}>
                <div className="px-2 py-0.5 text-[10px] font-semibold uppercase tracking-wider" style={{ color: 'var(--text-muted)' }}>
                  {t('indexes')} ({tbl.indexes.length})
                </div>
                {tbl.indexes.map((idx) => (
                  <div
                    key={idx.name}
                    title={idx.expression ? `${idx.name} (${idx.expression})` : `${idx.name} (${idx.columns.join(', ')})`}
                    className="flex items-center justify-between gap-1.5 px-2 py-1 text-[11px]"
                  >
                    <div className="flex items-center gap-1.5 min-w-0">
                      <ListTree className="w-3 h-3 shrink-0" style={{ color: idx.kind === 'inverted' ? 'var(--violet)' : 'var(--emerald)' }} />
                      <span className="truncate font-mono-code" style={{ color: 'var(--text-secondary)' }}>
                        {idx.name}
                      </span>
                    </div>
                    <div className="flex items-center gap-1 shrink-0">
                      {idx.unique && (
                        <span className="px-1 rounded text-[9px] font-semibold" style={{ backgroundColor: 'var(--amber-soft)', color: 'var(--amber)' }}>
                          UNQ
                        </span>
                      )}
                      <span
                        className="px-1 rounded text-[9px] font-semibold uppercase"
                        style={{
                          backgroundColor: idx.kind === 'inverted' ? 'var(--violet-soft)' : 'var(--bg-panel)',
                          color: idx.kind === 'inverted' ? 'var(--violet)' : 'var(--text-muted)',
                        }}
                      >
                        {idx.kind}
                      </span>
                      {idx.state === 'write_only' && (
                        <span className="px-1 rounded text-[9px]" style={{ backgroundColor: 'var(--amber-soft)', color: 'var(--amber)' }}>
                          BUILDING
                        </span>
                      )}
                    </div>
                  </div>
                ))}
              </div>
            )}

            {/* Foreign Keys */}
            {tbl.foreign_keys.length > 0 && (
              <div className="mt-1 pt-1 border-t" style={{ borderColor: 'var(--border-subtle)' }}>
                <div className="px-2 py-0.5 text-[10px] font-semibold uppercase tracking-wider" style={{ color: 'var(--text-muted)' }}>
                  {t('foreignKeys')}
                </div>
                {tbl.foreign_keys.map((fk) => (
                  <div
                    key={fk.name}
                    title={`${fk.columns.join(', ')} -> ${fk.ref_table}(${fk.ref_columns.join(', ')}) ON DELETE ${fk.on_delete}`}
                    className="flex items-center gap-1.5 px-2 py-0.5 text-[10px] font-mono-code truncate"
                    style={{ color: 'var(--text-secondary)' }}
                  >
                    <Link2 className="w-3 h-3 shrink-0" style={{ color: 'var(--accent)' }} />
                    <span className="truncate">
                      {fk.columns.join(',')} → {fk.ref_table}({fk.ref_columns.join(',')})
                    </span>
                  </div>
                ))}
              </div>
            )}

            {/* Triggers on this table */}
            {tblTriggers.length > 0 && (
              <div className="mt-1 pt-1 border-t" style={{ borderColor: 'var(--border-subtle)' }}>
                <div className="px-2 py-0.5 text-[10px] font-semibold uppercase tracking-wider" style={{ color: 'var(--text-muted)' }}>
                  {t('triggers')}
                </div>
                {tblTriggers.map((tr) => (
                  <div
                    key={tr.name}
                    onClick={() => setDdlModal({ title: `TRIGGER ${tr.name}`, ddl: `${tr.timing.toUpperCase()} ${tr.event.toUpperCase()} ON ${tr.table_name}\n${tr.body_sql}` })}
                    className="flex items-center justify-between gap-1.5 px-2 py-0.5 text-[10px] font-mono-code cursor-pointer rounded hover:bg-[var(--bg-hover)]"
                    style={{ color: 'var(--text-secondary)' }}
                  >
                    <div className="flex items-center gap-1.5 min-w-0">
                      <Zap className="w-3 h-3 shrink-0" style={{ color: 'var(--amber)' }} />
                      <span className="truncate">{tr.name}</span>
                    </div>
                    <span className="uppercase text-[9px]" style={{ color: 'var(--text-muted)' }}>
                      {tr.timing} {tr.event}
                    </span>
                  </div>
                ))}
              </div>
            )}
          </div>
        )}
      </div>
    );
  };

  const renderView = (v: ViewSchemaSummary) => (
    <div
      key={v.name}
      className="group flex items-center gap-1.5 px-2 py-1.5 rounded-md cursor-pointer transition-colors hover:bg-[var(--bg-hover)]"
      onClick={() => onInsertText(`\`${v.name}\``)}
    >
      <Eye className="w-3.5 h-3.5 shrink-0" style={{ color: 'var(--violet)' }} />
      <span className="flex-1 truncate font-mono-code text-[12px]" style={{ color: 'var(--text-primary)' }}>
        {v.name}
      </span>
      <div className="hidden group-hover:flex items-center gap-0.5">
        <button
          type="button"
          title={t('previewRows')}
          onClick={(e) => {
            e.stopPropagation();
            onPreviewTable(v.name);
          }}
          className="p-1 rounded hover:bg-[var(--accent-soft)]"
          style={{ color: 'var(--emerald)' }}
        >
          <Play className="w-3 h-3" />
        </button>
        <button
          type="button"
          title={t('viewDdl')}
          onClick={(e) => {
            e.stopPropagation();
            setDdlModal({ title: `VIEW ${v.name}`, ddl: v.ddl });
          }}
          className="p-1 rounded hover:bg-[var(--accent-soft)]"
          style={{ color: 'var(--accent)' }}
        >
          <Code2 className="w-3 h-3" />
        </button>
      </div>
    </div>
  );

  return (
    <div className="flex flex-col h-full min-h-0">
      {/* Search + Refresh bar */}
      <div className="p-2 flex items-center gap-1.5 border-b shrink-0" style={{ borderColor: 'var(--border-subtle)' }}>
        <div
          className="flex-1 flex items-center gap-1.5 px-2 py-1 rounded-md border"
          style={{
            backgroundColor: 'var(--bg-input)',
            borderColor: 'var(--border-subtle)',
          }}
        >
          <Search className="w-3.5 h-3.5 shrink-0" style={{ color: 'var(--text-muted)' }} />
          <input
            type="text"
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
            placeholder={t('filterSchema')}
            className="w-full bg-transparent text-[12px] outline-none"
            style={{ color: 'var(--text-primary)' }}
          />
          {filter && (
            <button type="button" onClick={() => setFilter('')} style={{ color: 'var(--text-muted)' }}>
              <X className="w-3 h-3" />
            </button>
          )}
        </div>
        <button
          type="button"
          onClick={onRefresh}
          title={t('refresh')}
          className="p-1.5 rounded-md border transition-colors hover:bg-[var(--bg-hover)]"
          style={{
            backgroundColor: 'var(--bg-panel)',
            borderColor: 'var(--border-subtle)',
            color: 'var(--text-secondary)',
          }}
        >
          <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin' : ''}`} />
        </button>
      </div>

      {/* Snapshot context indicator */}
      {(asOfLsn !== undefined || activeTxId) && (
        <div
          className="px-2.5 py-1.5 text-[10px] font-mono-code border-b flex items-center justify-between shrink-0"
          style={{
            backgroundColor: 'var(--amber-soft)',
            borderColor: 'var(--border-subtle)',
            color: 'var(--amber)',
          }}
        >
          <span>{asOfLsn !== undefined ? `SNAPSHOT @ LSN ${asOfLsn}` : 'TX UNCOMMITTED VIEW'}</span>
        </div>
      )}

      {/* Body */}
      <div className="flex-1 overflow-y-auto p-2 flex flex-col gap-3">
        {error ? (
          <div
            className="rounded-lg border p-3 text-[12px] flex flex-col gap-2"
            style={{
              backgroundColor: 'var(--rose-soft)',
              borderColor: 'var(--rose)',
              color: 'var(--rose)',
            }}
          >
            <div className="flex items-start gap-2">
              <ShieldAlert className="w-4 h-4 shrink-0 mt-0.5" />
              <div>{error.isAuth ? t('schemaAuthRequired') : error.message}</div>
            </div>
            {error.isAuth && (
              <button
                type="button"
                onClick={onOpenConnectionSettings}
                className="self-start px-2.5 py-1 rounded text-[11px] font-medium text-white"
                style={{ backgroundColor: 'var(--accent)' }}
              >
                {t('openConnectionSettings')}
              </button>
            )}
          </div>
        ) : !schema || (schema.tables.length === 0 && schema.views.length === 0) ? (
          <div className="flex flex-col items-center text-center px-3 py-8 gap-2.5">
            <div
              className="w-10 h-10 rounded-xl flex items-center justify-center"
              style={{ backgroundColor: 'var(--accent-soft)', color: 'var(--accent)' }}
            >
              <Sparkles className="w-5 h-5" />
            </div>
            <div className="text-[12px] font-semibold" style={{ color: 'var(--text-primary)' }}>
              {t('emptyDbTitle')}
            </div>
            <p className="text-[11px] leading-relaxed m-0" style={{ color: 'var(--text-muted)' }}>
              {t('emptyDbDesc')}
            </p>
            <button
              type="button"
              onClick={onLoadSampleSql}
              className="mt-1 flex items-center gap-1.5 px-3 py-1.5 rounded-md text-[12px] font-medium text-white transition-opacity hover:opacity-90"
              style={{ backgroundColor: 'var(--accent)' }}
            >
              <Sparkles className="w-3.5 h-3.5" />
              <span>{t('loadSampleSql')}</span>
            </button>
          </div>
        ) : (
          <>
            <div>
              <div className="px-2 pb-1 text-[10px] font-semibold uppercase tracking-wider flex items-center justify-between" style={{ color: 'var(--text-muted)' }}>
                <span>{t('tables')}</span>
                <span className="font-mono-code">{tables.length}</span>
              </div>
              {tables.length === 0 ? (
                <div className="px-2 py-2 text-[11px]" style={{ color: 'var(--text-muted)' }}>
                  {t('noMatches')}
                </div>
              ) : (
                <div className="flex flex-col gap-0.5">{tables.map(renderTable)}</div>
              )}
            </div>

            {views.length > 0 && (
              <div>
                <div className="px-2 pb-1 text-[10px] font-semibold uppercase tracking-wider flex items-center justify-between" style={{ color: 'var(--text-muted)' }}>
                  <span>{t('views')}</span>
                  <span className="font-mono-code">{views.length}</span>
                </div>
                <div className="flex flex-col gap-0.5">{views.map(renderView)}</div>
              </div>
            )}
          </>
        )}
      </div>

      {/* DDL Modal */}
      {ddlModal && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/55 backdrop-blur-[2px] p-4"
          onClick={() => setDdlModal(null)}
        >
          <div
            className="w-full max-w-2xl rounded-xl border shadow-2xl overflow-hidden flex flex-col max-h-[80vh]"
            style={{ backgroundColor: 'var(--bg-surface)', borderColor: 'var(--border-strong)' }}
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between px-4 py-3 border-b" style={{ borderColor: 'var(--border-subtle)' }}>
              <span className="font-semibold text-[13px] font-mono-code" style={{ color: 'var(--text-primary)' }}>
                {t('ddlModalTitle')} — {ddlModal.title}
              </span>
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  onClick={copyDdl}
                  className="flex items-center gap-1 px-2.5 py-1 rounded border text-[11px] font-medium hover:bg-[var(--bg-hover)]"
                  style={{ borderColor: 'var(--border-strong)', color: 'var(--text-primary)' }}
                >
                  {copiedDdl ? <Check className="w-3.5 h-3.5" style={{ color: 'var(--emerald)' }} /> : <Copy className="w-3.5 h-3.5" />}
                  <span>{copiedDdl ? t('copied') : t('copyDdl')}</span>
                </button>
                <button type="button" onClick={() => setDdlModal(null)} className="p-1 rounded hover:bg-[var(--bg-hover)]" style={{ color: 'var(--text-secondary)' }}>
                  <X className="w-4 h-4" />
                </button>
              </div>
            </div>
            <pre
              className="p-4 m-0 overflow-auto text-[12px] font-mono-code leading-relaxed select-text"
              style={{ backgroundColor: 'var(--editor-bg)', color: 'var(--text-primary)' }}
            >
              {ddlModal.ddl}
            </pre>
          </div>
        </div>
      )}
    </div>
  );
};
