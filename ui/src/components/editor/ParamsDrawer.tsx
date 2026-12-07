import React from 'react';
import { Plus, Trash2 } from 'lucide-react';
import type { ParamValueType, QueryParamItem } from '../../api/types';
import { useI18n } from '../../i18n';

interface ParamsDrawerProps {
  open: boolean;
  detectedCount: number;
  params: QueryParamItem[];
  rawMode: boolean;
  rawJson: string;
  onChangeParams: (next: QueryParamItem[]) => void;
  onToggleRawMode: (raw: boolean) => void;
  onChangeRawJson: (json: string) => void;
}

export const ParamsDrawer: React.FC<ParamsDrawerProps> = ({
  open,
  detectedCount,
  params,
  rawMode,
  rawJson,
  onChangeParams,
  onToggleRawMode,
  onChangeRawJson,
}) => {
  const { t } = useI18n();
  if (!open) return null;

  const effectiveCount = Math.max(detectedCount, params.length);
  const rows: QueryParamItem[] = Array.from({ length: effectiveCount }, (_, i) =>
    params[i] ?? { type: 'auto', value: '' },
  );

  const updateRow = (idx: number, patch: Partial<QueryParamItem>) => {
    const next = [...rows];
    next[idx] = { ...next[idx], ...patch };
    onChangeParams(next);
  };

  const addRow = () => {
    onChangeParams([...rows, { type: 'auto', value: '' }]);
  };

  const removeRow = (idx: number) => {
    onChangeParams(rows.filter((_, i) => i !== idx));
  };

  const typeOptions: { value: ParamValueType; label: string }[] = [
    { value: 'auto', label: t('paramTypeAuto') },
    { value: 'string', label: t('paramTypeString') },
    { value: 'number', label: t('paramTypeNumber') },
    { value: 'boolean', label: t('paramTypeBoolean') },
    { value: 'null', label: t('paramTypeNull') },
    { value: 'json', label: t('paramTypeJson') },
    { value: 'hex', label: t('paramTypeHex') },
  ];

  return (
    <div
      className="border-b px-3 py-2 shrink-0 max-h-48 overflow-y-auto"
      style={{
        backgroundColor: 'var(--bg-panel)',
        borderColor: 'var(--border-subtle)',
      }}
    >
      <div className="flex items-center justify-between mb-2">
        <div className="flex items-center gap-2 text-[11px] font-semibold" style={{ color: 'var(--text-secondary)' }}>
          <span>{t('paramsTitle')}</span>
          <span className="font-mono-code text-[10px] px-1.5 py-0.5 rounded" style={{ backgroundColor: 'var(--bg-elevated)', color: 'var(--text-muted)' }}>
            {detectedCount > 0 ? `${t('paramsDetected')}: ${detectedCount}` : t('paramsNone')}
          </span>
        </div>
        <div className="flex items-center gap-2">
          {!rawMode && (
            <button
              type="button"
              onClick={addRow}
              className="flex items-center gap-1 px-2 py-0.5 rounded border text-[11px] hover:bg-[var(--bg-hover)]"
              style={{ borderColor: 'var(--border-strong)', color: 'var(--text-primary)' }}
            >
              <Plus className="w-3 h-3" />
              <span>{t('addParam')}</span>
            </button>
          )}
          <button
            type="button"
            onClick={() => onToggleRawMode(!rawMode)}
            className="px-2 py-0.5 rounded text-[11px] font-medium hover:bg-[var(--bg-hover)]"
            style={{ color: 'var(--accent)' }}
          >
            {rawMode ? t('formMode') : t('rawJsonMode')}
          </button>
        </div>
      </div>

      {rawMode ? (
        <textarea
          value={rawJson}
          onChange={(e) => onChangeRawJson(e.target.value)}
          rows={2}
          placeholder='["order", 80, true, null, {"$smdb_hex": "deadbeef"}]'
          className="w-full px-2.5 py-1.5 rounded-md border text-[12px] font-mono-code outline-none focus:border-[var(--accent)]"
          style={{
            backgroundColor: 'var(--bg-input)',
            borderColor: 'var(--border-strong)',
            color: 'var(--text-primary)',
          }}
        />
      ) : rows.length === 0 ? (
        <div className="text-[11px] py-1" style={{ color: 'var(--text-muted)' }}>
          {t('paramsNone')}
        </div>
      ) : (
        <div className="grid grid-cols-1 md:grid-cols-2 gap-1.5">
          {rows.map((row, idx) => (
            <div key={idx} className="flex items-center gap-1.5">
              <span
                className="w-7 text-center font-mono-code text-[11px] font-semibold shrink-0"
                style={{ color: idx < detectedCount ? 'var(--accent)' : 'var(--text-muted)' }}
              >
                ?{idx + 1}
              </span>
              <select
                value={row.type}
                onChange={(e) => updateRow(idx, { type: e.target.value as ParamValueType })}
                className="px-1.5 py-1 rounded border text-[11px] outline-none shrink-0"
                style={{
                  backgroundColor: 'var(--bg-input)',
                  borderColor: 'var(--border-strong)',
                  color: 'var(--text-primary)',
                }}
              >
                {typeOptions.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.label}
                  </option>
                ))}
              </select>
              {row.type === 'null' ? (
                <div
                  className="flex-1 px-2 py-1 rounded border text-[11px] font-mono-code italic"
                  style={{
                    backgroundColor: 'var(--bg-surface)',
                    borderColor: 'var(--border-subtle)',
                    color: 'var(--text-muted)',
                  }}
                >
                  NULL
                </div>
              ) : row.type === 'boolean' ? (
                <select
                  value={row.value || 'true'}
                  onChange={(e) => updateRow(idx, { value: e.target.value })}
                  className="flex-1 px-2 py-1 rounded border text-[12px] font-mono-code outline-none"
                  style={{
                    backgroundColor: 'var(--bg-input)',
                    borderColor: 'var(--border-strong)',
                    color: 'var(--text-primary)',
                  }}
                >
                  <option value="true">true</option>
                  <option value="false">false</option>
                </select>
              ) : (
                <input
                  type="text"
                  value={row.value}
                  onChange={(e) => updateRow(idx, { value: e.target.value })}
                  placeholder={row.type === 'hex' ? 'deadbeef' : t('paramPlaceholder')}
                  className="flex-1 min-w-0 px-2 py-1 rounded border text-[12px] font-mono-code outline-none focus:border-[var(--accent)]"
                  style={{
                    backgroundColor: 'var(--bg-input)',
                    borderColor: 'var(--border-strong)',
                    color: 'var(--text-primary)',
                  }}
                />
              )}
              {idx >= detectedCount && (
                <button
                  type="button"
                  onClick={() => removeRow(idx)}
                  className="p-1 rounded hover:bg-[var(--rose-soft)]"
                  style={{ color: 'var(--rose)' }}
                >
                  <Trash2 className="w-3 h-3" />
                </button>
              )}
            </div>
          ))}
        </div>
      )}
    </div>
  );
};
