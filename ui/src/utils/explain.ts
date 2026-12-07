export type AccessRisk = 'optimal' | 'good' | 'info' | 'warn';
export type PlanStepCategory = 'scan' | 'join' | 'filter' | 'agg' | 'window' | 'sort' | 'limit' | 'cte' | 'other';

export interface ExplainStep {
  op: string;
  detail: string;
  raw: string;
  category: PlanStepCategory;
}

export interface ExplainPlanData {
  selectType: string;
  table: string;
  accessType: string;
  accessRisk: AccessRisk;
  possibleKeys: string[];
  usedKey: string | null;
  planRaw: string;
  steps: ExplainStep[];
  ctes: string[];
  hasWindow: boolean;
  hasAggregate: boolean;
  hasSort: boolean;
  hasLimit: boolean;
  prunedBlobs: number;
  extra: string;
  rawJson: unknown;
}

function classifyAccessRisk(accessType: string): AccessRisk {
  const lower = accessType.toLowerCase();
  if (lower === 'const' || lower === 'ref') return 'optimal';
  if (lower === 'range' || lower === 'index_merge') return 'good';
  if (lower === 'all') return 'warn';
  return 'info';
}

function classifyStep(op: string): PlanStepCategory {
  const l = op.toLowerCase();
  if (l.includes('cte')) return 'cte';
  if (l.includes('join')) return 'join';
  if (l.includes('scan') || l.includes('get') || l.includes('index') || l.includes('projection')) return 'scan';
  if (l.includes('filter')) return 'filter';
  if (l.includes('agg')) return 'agg';
  if (l.includes('window')) return 'window';
  if (l.includes('sort')) return 'sort';
  if (l.includes('limit')) return 'limit';
  return 'other';
}

function parseStep(raw: string): ExplainStep {
  const trimmed = raw.trim();
  const parenIdx = trimmed.indexOf('(');
  if (parenIdx !== -1 && trimmed.endsWith(')')) {
    const op = trimmed.slice(0, parenIdx).trim();
    const detail = trimmed.slice(parenIdx + 1, -1).trim();
    return { op, detail, raw: trimmed, category: classifyStep(op) };
  }
  return { op: trimmed, detail: '', raw: trimmed, category: classifyStep(trimmed) };
}

export function parseExplainPayload(rows: unknown[][]): ExplainPlanData | null {
  if (!rows || rows.length === 0 || rows[0].length === 0) return null;
  const firstCell = rows[0][0];
  let obj: Record<string, unknown> | null = null;

  if (typeof firstCell === 'string') {
    try {
      const parsed = JSON.parse(firstCell);
      if (parsed && typeof parsed === 'object') obj = parsed as Record<string, unknown>;
    } catch {
      return null;
    }
  } else if (firstCell && typeof firstCell === 'object') {
    obj = firstCell as Record<string, unknown>;
  }
  if (!obj) return null;

  const qb = (obj.query_block as Record<string, unknown> | undefined) ?? obj;
  if (typeof qb.plan !== 'string' && typeof qb.access_type !== 'string') return null;

  const planRaw = String(qb.plan ?? '');
  const steps = planRaw
    .split('->')
    .map((s) => s.trim())
    .filter(Boolean)
    .map(parseStep);
  const accessType = String(qb.access_type ?? 'UNKNOWN');

  return {
    selectType: String(qb.select_type ?? 'SIMPLE'),
    table: String(qb.table ?? ''),
    accessType,
    accessRisk: classifyAccessRisk(accessType),
    possibleKeys: Array.isArray(qb.possible_keys) ? qb.possible_keys.map(String) : [],
    usedKey: qb.key ? String(qb.key) : null,
    planRaw,
    steps,
    ctes: Array.isArray(qb.ctes) ? qb.ctes.map(String) : [],
    hasWindow: Boolean(qb.has_window),
    hasAggregate: Boolean(qb.has_aggregate),
    hasSort: Boolean(qb.has_sort),
    hasLimit: Boolean(qb.has_limit),
    prunedBlobs: Number(qb.pruned_blobs ?? 0),
    extra: String(qb.extra ?? ''),
    rawJson: obj,
  };
}
