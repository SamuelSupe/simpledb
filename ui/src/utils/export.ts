import type { ColumnMeta } from '../api/types';

export function formatCellPlain(value: unknown): string {
  if (value === null || value === undefined) return '';
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

function escapeCsvCell(val: string): string {
  if (/[",\r\n]/.test(val)) {
    return `"${val.replace(/"/g, '""')}"`;
  }
  return val;
}

export function toCsv(columns: ColumnMeta[], rows: unknown[][], includeBom = true): string {
  const header = columns.map((c) => escapeCsvCell(c.name)).join(',');
  const lines = rows.map((r) =>
    columns.map((_, idx) => escapeCsvCell(formatCellPlain(r[idx]))).join(','),
  );
  const body = [header, ...lines].join('\r\n');
  return includeBom ? `\uFEFF${body}` : body;
}

export function toJson(columns: ColumnMeta[], rows: unknown[][]): string {
  const objects = rows.map((r) => {
    const obj: Record<string, unknown> = {};
    columns.forEach((c, idx) => {
      obj[c.name] = r[idx] ?? null;
    });
    return obj;
  });
  return JSON.stringify(objects, null, 2);
}

export function toJsonl(columns: ColumnMeta[], rows: unknown[][]): string {
  return rows
    .map((r) => {
      const obj: Record<string, unknown> = {};
      columns.forEach((c, idx) => {
        obj[c.name] = r[idx] ?? null;
      });
      return JSON.stringify(obj);
    })
    .join('\n');
}

function escapeSqlString(s: string): string {
  return s
    .replace(/\\/g, '\\\\')
    .replace(/'/g, "''")
    .replace(/\r/g, '\\r')
    .replace(/\n/g, '\\n')
    .replace(/\0/g, '\\0');
}

function sqlLiteral(val: unknown): string {
  if (val === null || val === undefined) return 'NULL';
  if (typeof val === 'boolean') return val ? 'TRUE' : 'FALSE';
  if (typeof val === 'number') return Number.isFinite(val) ? String(val) : 'NULL';
  if (typeof val === 'object') {
    return `'${escapeSqlString(JSON.stringify(val))}'`;
  }
  return `'${escapeSqlString(String(val))}'`;
}

export function toSqlInsert(tableName: string, columns: ColumnMeta[], rows: unknown[][]): string {
  if (columns.length === 0 || rows.length === 0) return '';
  const safeTable = tableName.replace(/`/g, '``') || 'exported_table';
  const colList = columns.map((c) => `\`${c.name.replace(/`/g, '``')}\``).join(', ');
  return rows
    .map((r) => {
      const vals = columns.map((_, idx) => sqlLiteral(r[idx])).join(', ');
      return `INSERT INTO \`${safeTable}\` (${colList}) VALUES (${vals});`;
    })
    .join('\n');
}

export function toTsv(columns: ColumnMeta[], rows: unknown[][]): string {
  const header = columns.map((c) => c.name).join('\t');
  const body = rows.map((r) =>
    columns.map((_, idx) => formatCellPlain(r[idx]).replace(/[\t\r\n]/g, ' ')).join('\t'),
  );
  return [header, ...body].join('\n');
}

export function toMarkdownTable(columns: ColumnMeta[], rows: unknown[][]): string {
  if (columns.length === 0) return '';
  const esc = (s: string) => s.replace(/\|/g, '\\|').replace(/\r?\n/g, ' ');
  const header = `| ${columns.map((c) => esc(c.name)).join(' | ')} |`;
  const sep = `| ${columns.map(() => '---').join(' | ')} |`;
  const body = rows.map(
    (r) =>
      `| ${columns
        .map((_, idx) => {
          const v = r[idx];
          return v === null || v === undefined ? '*NULL*' : esc(formatCellPlain(v));
        })
        .join(' | ')} |`,
  );
  return [header, sep, ...body].join('\n');
}

export function downloadTextFile(filename: string, content: string, mime: string): void {
  const blob = new Blob([content], { type: mime });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  URL.revokeObjectURL(url);
}
