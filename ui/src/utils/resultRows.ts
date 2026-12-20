import { formatCellPlain } from './export';

export function matchesFilter(row: unknown[], query: string): boolean {
  return row.some((cell) => formatCellPlain(cell).toLowerCase().includes(query));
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
    // Distinct BIGINT strings can round to the same JS number.
    if (na === nb && !Number.isSafeInteger(na) && /^-?\d+$/.test(sa) && /^-?\d+$/.test(sb)) {
      const left = BigInt(sa);
      const right = BigInt(sb);
      return left === right ? 0 : left < right ? -1 : 1;
    }
    return na - nb;
  }
  return sa.localeCompare(sb);
}

// Keep row references stable so the inspector follows the same record across sorts.
export function visibleResultRows(rows: unknown[][], filter: string, sortColumn: number | null, direction: 'asc' | 'desc') {
  const query = filter.trim().toLowerCase();
  const visible = query ? rows.filter((row) => matchesFilter(row, query)) : rows;
  if (sortColumn === null) return visible;
  const sign = direction === 'asc' ? 1 : -1;
  return [...visible].sort((a, b) => compareCells(a[sortColumn], b[sortColumn]) * sign);
}
