import React, { useState } from 'react';
import {
  AlertTriangle,
  ArrowRight,
  CheckCircle2,
  Code2,
  Cpu,
  KeyRound,
  Layers,
  Sparkles,
} from 'lucide-react';
import { useI18n } from '../../i18n';
import type { ExplainPlanData, PlanStepCategory } from '../../utils/explain';

interface ExplainViewProps {
  plan: ExplainPlanData | null;
}

function stepColors(category: PlanStepCategory): { bg: string; border: string; text: string } {
  switch (category) {
    case 'scan':
      return { bg: 'var(--accent-soft)', border: 'var(--accent)', text: 'var(--accent-text)' };
    case 'join':
      return { bg: 'var(--violet-soft)', border: 'var(--violet)', text: 'var(--violet)' };
    case 'filter':
      return { bg: 'var(--amber-soft)', border: 'var(--amber)', text: 'var(--amber)' };
    case 'agg':
    case 'window':
      return { bg: 'var(--violet-soft)', border: 'var(--violet)', text: 'var(--violet)' };
    case 'limit':
    case 'sort':
      return { bg: 'var(--emerald-soft)', border: 'var(--emerald)', text: 'var(--emerald)' };
    default:
      return { bg: 'var(--bg-panel)', border: 'var(--border-strong)', text: 'var(--text-primary)' };
  }
}

export const ExplainView: React.FC<ExplainViewProps> = ({ plan }) => {
  const { t } = useI18n();
  const [showRaw, setShowRaw] = useState(false);

  if (!plan) {
    return (
      <div className="h-full flex items-center justify-center p-6 text-center text-[12px]" style={{ color: 'var(--text-muted)' }}>
        {t('explainNoData')}
      </div>
    );
  }

  const riskStyle =
    plan.accessRisk === 'optimal'
      ? { bg: 'var(--emerald-soft)', color: 'var(--emerald)' }
      : plan.accessRisk === 'good'
        ? { bg: 'var(--accent-soft)', color: 'var(--accent-text)' }
        : plan.accessRisk === 'warn'
          ? { bg: 'var(--rose-soft)', color: 'var(--rose)' }
          : { bg: 'var(--violet-soft)', color: 'var(--violet)' };

  const features = [
    plan.ctes.length > 0 ? `CTE (${plan.ctes.join(', ')})` : null,
    plan.hasAggregate ? 'Aggregate' : null,
    plan.hasWindow ? 'Window' : null,
    plan.hasSort ? 'Sort / Filesort' : null,
    plan.hasLimit ? 'Limit' : null,
  ].filter(Boolean) as string[];

  const hints: { tone: 'warn' | 'ok' | 'info'; text: string }[] = [];
  if (plan.accessType.toUpperCase() === 'ALL') {
    hints.push({ tone: 'warn', text: t('explainHintFullScan') });
  } else if (plan.accessRisk === 'optimal') {
    hints.push({ tone: 'ok', text: t('explainHintOptimal') });
  }
  if (plan.extra.toLowerCase().includes('inverted')) {
    hints.push({ tone: 'info', text: t('explainHintInverted') });
  }
  if (plan.prunedBlobs > 0) {
    hints.push({ tone: 'ok', text: `${t('explainHintBlobPruned')} (${plan.prunedBlobs})` });
  }

  return (
    <div className="h-full overflow-auto p-4 flex flex-col gap-4">
      {/* Top KPI Cards */}
      <div className="explain-stats grid gap-3">
        <div className="rounded-lg border p-3" style={{ backgroundColor: 'var(--bg-panel)', borderColor: 'var(--border-subtle)' }}>
          <div className="text-[10px] font-semibold uppercase tracking-wider mb-1.5" style={{ color: 'var(--text-muted)' }}>
            {t('explainAccessType')}
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <span
              className="px-2 py-0.5 rounded font-mono-code text-[12px] font-bold"
              style={{ backgroundColor: riskStyle.bg, color: riskStyle.color }}
            >
              {plan.accessType}
            </span>
            <span className="font-mono-code text-[11px] truncate" style={{ color: 'var(--text-secondary)' }}>
              {plan.selectType}
              {plan.table ? ` · ${plan.table}` : ''}
            </span>
          </div>
        </div>

        <div className="rounded-lg border p-3" style={{ backgroundColor: 'var(--bg-panel)', borderColor: 'var(--border-subtle)' }}>
          <div className="text-[10px] font-semibold uppercase tracking-wider mb-1.5" style={{ color: 'var(--text-muted)' }}>
            {t('explainUsedKey')}
          </div>
          <div className="flex items-center gap-1.5 font-mono-code text-[12px] font-semibold">
            <KeyRound className="w-3.5 h-3.5 shrink-0" style={{ color: plan.usedKey ? 'var(--emerald)' : 'var(--text-muted)' }} />
            <span style={{ color: plan.usedKey ? 'var(--emerald)' : 'var(--text-muted)' }}>
              {plan.usedKey ?? t('explainNone')}
            </span>
          </div>
        </div>

        <div className="rounded-lg border p-3" style={{ backgroundColor: 'var(--bg-panel)', borderColor: 'var(--border-subtle)' }}>
          <div className="text-[10px] font-semibold uppercase tracking-wider mb-1.5" style={{ color: 'var(--text-muted)' }}>
            {t('explainPossibleKeys')}
          </div>
          <div className="flex flex-wrap gap-1">
            {plan.possibleKeys.length === 0 ? (
              <span className="text-[11px] font-mono-code" style={{ color: 'var(--text-muted)' }}>
                {t('explainNone')}
              </span>
            ) : (
              plan.possibleKeys.map((k) => {
                const active = k === plan.usedKey;
                return (
                  <span
                    key={k}
                    className="px-1.5 py-0.5 rounded font-mono-code text-[10px]"
                    style={{
                      backgroundColor: active ? 'var(--emerald-soft)' : 'var(--bg-surface)',
                      color: active ? 'var(--emerald)' : 'var(--text-secondary)',
                      border: `1px solid ${active ? 'var(--emerald)' : 'var(--border-subtle)'}`,
                    }}
                  >
                    {k}
                  </span>
                );
              })
            )}
          </div>
        </div>

        <div className="rounded-lg border p-3" style={{ backgroundColor: 'var(--bg-panel)', borderColor: 'var(--border-subtle)' }}>
          <div className="text-[10px] font-semibold uppercase tracking-wider mb-1.5" style={{ color: 'var(--text-muted)' }}>
            {t('explainPrunedBlobs')} / {t('explainFeatures')}
          </div>
          <div className="flex flex-wrap gap-1">
            {plan.prunedBlobs > 0 && (
              <span className="px-1.5 py-0.5 rounded font-mono-code text-[10px] font-semibold" style={{ backgroundColor: 'var(--emerald-soft)', color: 'var(--emerald)' }}>
                Pruned Blobs: {plan.prunedBlobs}
              </span>
            )}
            {features.map((f) => (
              <span
                key={f}
                className="px-1.5 py-0.5 rounded font-mono-code text-[10px]"
                style={{ backgroundColor: 'var(--bg-surface)', color: 'var(--text-secondary)' }}
              >
                {f}
              </span>
            ))}
            {plan.prunedBlobs === 0 && features.length === 0 && (
              <span className="text-[11px] font-mono-code" style={{ color: 'var(--text-muted)' }}>
                Direct OLTP
              </span>
            )}
          </div>
        </div>
      </div>

      {/* Operator Pipeline Flow */}
      <div className="rounded-lg border p-4" style={{ backgroundColor: 'var(--bg-panel)', borderColor: 'var(--border-subtle)' }}>
        <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
          <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase tracking-wider" style={{ color: 'var(--text-secondary)' }}>
            <Cpu className="w-3.5 h-3.5" style={{ color: 'var(--accent-text)' }} />
            <span>{t('explainPipeline')}</span>
          </div>
          <button
            type="button"
            onClick={() => setShowRaw((s) => !s)}
            className="flex items-center gap-1 px-2 py-0.5 rounded border text-[11px] hover:bg-[var(--bg-hover)]"
            style={{ borderColor: 'var(--border-strong)', color: 'var(--text-secondary)' }}
          >
            <Code2 className="w-3 h-3" />
            <span>{t('explainRawJson')}</span>
          </button>
        </div>

        <div className="flex items-center flex-wrap gap-2">
          {plan.steps.map((step, idx) => {
            const colors = stepColors(step.category);
            return (
              <React.Fragment key={`${step.raw}-${idx}`}>
                <div
                  className="rounded-lg border px-3 py-2 flex flex-col gap-0.5 min-w-[120px]"
                  style={{
                    backgroundColor: colors.bg,
                    borderColor: colors.border,
                  }}
                >
                  <div className="text-[10px] font-mono-code opacity-75" style={{ color: colors.text }}>
                    #{idx + 1} · {step.category.toUpperCase()}
                  </div>
                  <div className="font-mono-code text-[12px] font-bold" style={{ color: colors.text }}>
                    {step.op}
                  </div>
                  {step.detail && (
                    <div className="font-mono-code text-[11px]" style={{ color: 'var(--text-primary)' }}>
                      {step.detail}
                    </div>
                  )}
                </div>
                {idx < plan.steps.length - 1 && (
                  <ArrowRight className="w-4 h-4 shrink-0" style={{ color: 'var(--text-muted)' }} />
                )}
              </React.Fragment>
            );
          })}
        </div>

        {plan.extra && (
          <div className="mt-3 pt-2.5 border-t flex items-center gap-2 text-[11px]" style={{ borderColor: 'var(--border-subtle)', color: 'var(--text-secondary)' }}>
            <Layers className="w-3.5 h-3.5 shrink-0" style={{ color: 'var(--text-muted)' }} />
            <span className="font-semibold">{t('explainExtra')}:</span>
            <span className="font-mono-code">{plan.extra}</span>
          </div>
        )}
      </div>

      {/* Hints */}
      {hints.length > 0 && (
        <div className="flex flex-col gap-2">
          {hints.map((h, i) => (
            <div
              key={i}
              className="flex items-start gap-2 rounded-lg border px-3 py-2 text-[12px]"
              style={{
                backgroundColor:
                  h.tone === 'warn'
                    ? 'var(--amber-soft)'
                    : h.tone === 'ok'
                      ? 'var(--emerald-soft)'
                      : 'var(--accent-soft)',
                borderColor:
                  h.tone === 'warn'
                    ? 'var(--amber)'
                    : h.tone === 'ok'
                      ? 'var(--emerald)'
                      : 'var(--accent)',
                color: 'var(--text-primary)',
              }}
            >
              {h.tone === 'warn' ? (
                <AlertTriangle className="w-4 h-4 shrink-0 mt-0.5" style={{ color: 'var(--amber)' }} />
              ) : h.tone === 'ok' ? (
                <CheckCircle2 className="w-4 h-4 shrink-0 mt-0.5" style={{ color: 'var(--emerald)' }} />
              ) : (
                <Sparkles className="w-4 h-4 shrink-0 mt-0.5" style={{ color: 'var(--accent-text)' }} />
              )}
              <span>{h.text}</span>
            </div>
          ))}
        </div>
      )}

      {/* Raw JSON */}
      {showRaw && (
        <pre
          className="m-0 p-3 rounded-lg border text-[11px] font-mono-code overflow-auto select-text"
          style={{
            backgroundColor: 'var(--editor-bg)',
            borderColor: 'var(--border-subtle)',
            color: 'var(--text-primary)',
          }}
        >
          {JSON.stringify(plan.rawJson, null, 2)}
        </pre>
      )}
    </div>
  );
};
