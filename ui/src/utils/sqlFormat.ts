const NEWLINE_BEFORE_KEYWORDS = [
  'SELECT',
  'FROM',
  'WHERE',
  'LEFT JOIN',
  'RIGHT JOIN',
  'INNER JOIN',
  'OUTER JOIN',
  'CROSS JOIN',
  'JOIN',
  'ON',
  'GROUP BY',
  'HAVING',
  'ORDER BY',
  'LIMIT',
  'OFFSET',
  'UNION ALL',
  'UNION',
  'INTERSECT',
  'EXCEPT',
  'VALUES',
  'SET',
  'RETURNING',
];

const UPPER_KEYWORDS = new Set([
  'SELECT', 'FROM', 'WHERE', 'AND', 'OR', 'NOT', 'IN', 'IS', 'NULL', 'AS', 'ON',
  'JOIN', 'LEFT', 'RIGHT', 'INNER', 'OUTER', 'CROSS', 'GROUP', 'BY', 'HAVING',
  'ORDER', 'ASC', 'DESC', 'LIMIT', 'OFFSET', 'DISTINCT', 'UNION', 'ALL',
  'INSERT', 'INTO', 'VALUES', 'UPDATE', 'SET', 'DELETE', 'REPLACE',
  'CREATE', 'ALTER', 'DROP', 'TABLE', 'INDEX', 'UNIQUE', 'VIEW', 'TRIGGER',
  'DATABASE', 'IF', 'EXISTS', 'PRIMARY', 'KEY', 'FOREIGN', 'REFERENCES',
  'CONSTRAINT', 'CHECK', 'DEFAULT', 'AUTO_INCREMENT', 'GENERATED', 'ALWAYS',
  'STORED', 'VIRTUAL', 'COLLATE', 'USING', 'INVERTED', 'EXPLAIN', 'FORMAT',
  'WITH', 'RECURSIVE', 'OVER', 'PARTITION', 'ROWS', 'RANGE', 'BETWEEN',
  'PRECEDING', 'FOLLOWING', 'CURRENT', 'ROW', 'CASE', 'WHEN', 'THEN', 'ELSE', 'END',
  'BEGIN', 'COMMIT', 'ROLLBACK', 'SAVEPOINT', 'RELEASE', 'TO', 'SHOW', 'TABLES',
  'DATABASES', 'COLUMNS', 'USE', 'MEMBER', 'OF', 'CASCADE', 'RESTRICT',
]);

/**
 * Lightweight SQL formatter preserving quoted strings, backtick identifiers, and comments.
 */
export function formatSql(sql: string): string {
  const saved: string[] = [];
  let masked = '';
  let i = 0;
  const len = sql.length;

  const mask = (text: string, trailingNewline = false) => {
    const idx = saved.push(text) - 1;
    masked += `__SDB_PROTECTED_${idx}__${trailingNewline ? '\n' : ''}`;
  };

  while (i < len) {
    const ch = sql[i];
    const next = i + 1 < len ? sql[i + 1] : '';
    if ((ch === '-' && next === '-') || ch === '#') {
      const start = i;
      while (i < len && sql[i] !== '\n') i++;
      mask(sql.slice(start, i), true);
      continue;
    }
    if (ch === '/' && next === '*') {
      const start = i;
      i += 2;
      while (i + 1 < len && !(sql[i] === '*' && sql[i + 1] === '/')) i++;
      i = Math.min(len, i + 2);
      mask(sql.slice(start, i), false);
      continue;
    }
    if (ch === '\'' || ch === '"' || ch === '`') {
      const start = i;
      const q = ch;
      i++;
      while (i < len) {
        if (sql[i] === '\\' && q !== '`') {
          i += 2;
          continue;
        }
        if (sql[i] === q) {
          i++;
          if (i < len && sql[i] === q) {
            i++;
            continue;
          }
          break;
        }
        i++;
      }
      mask(sql.slice(start, i), false);
      continue;
    }
    masked += ch;
    i++;
  }

  let s = masked.replace(/[ \t]+/g, ' ');
  s = s.replace(/\b([A-Za-z_][A-Za-z0-9_]*)\b/g, (w) =>
    UPPER_KEYWORDS.has(w.toUpperCase()) ? w.toUpperCase() : w,
  );
  for (const kw of NEWLINE_BEFORE_KEYWORDS) {
    const re = new RegExp(`(?<!^|\\n)\\s+\\b${kw.replace(' ', '\\s+')}\\b`, 'g');
    s = s.replace(re, `\n${kw}`);
  }
  s = s.replace(/;\s*(?!$)/g, ';\n\n');

  const restored = s.replace(/__SDB_PROTECTED_(\d+)__/g, (_, idx) => saved[Number(idx)] ?? '');

  return restored
    .split('\n')
    .map((line) => line.trimEnd())
    .join('\n')
    .replace(/\n{3,}/g, '\n\n')
    .trim();
}
