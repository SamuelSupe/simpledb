import type { QueryParamItem } from '../api/types';

export interface SqlStatementSpan {
  text: string;
  start: number;
  end: number;
}

export type ControlCommand =
  | { kind: 'begin'; readOnly: boolean }
  | { kind: 'commit' }
  | { kind: 'rollback' }
  | { kind: 'savepoint'; name: string }
  | { kind: 'release_savepoint'; name: string }
  | { kind: 'rollback_to_savepoint'; name: string }
  | null;

interface Token {
  type: 'word' | 'semi' | 'qmark';
  value: string;
  start: number;
  end: number;
}

function lexSql(sql: string): Token[] {
  const tokens: Token[] = [];
  const len = sql.length;
  let i = 0;

  while (i < len) {
    const ch = sql[i];
    const next = i + 1 < len ? sql[i + 1] : '';

    // Whitespace
    if (ch <= ' ') {
      i++;
      continue;
    }
    // Line comment: -- or #
    if ((ch === '-' && next === '-') || ch === '#') {
      i += ch === '-' ? 2 : 1;
      while (i < len && sql[i] !== '\n') i++;
      continue;
    }
    // Block comment: /* ... */ (keep executable /*! ... */ tokens skipped for simple splitting/placeholders unless needed)
    if (ch === '/' && next === '*') {
      i += 2;
      while (i + 1 < len && !(sql[i] === '*' && sql[i + 1] === '/')) i++;
      i = Math.min(len, i + 2);
      continue;
    }
    // Quoted strings or backtick identifiers
    if (ch === '\'' || ch === '"' || ch === '`') {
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
      continue;
    }
    if (ch === ';') {
      tokens.push({ type: 'semi', value: ';', start: i, end: i + 1 });
      i++;
      continue;
    }
    if (ch === '?') {
      tokens.push({ type: 'qmark', value: '?', start: i, end: i + 1 });
      i++;
      continue;
    }
    if (/[A-Za-z0-9_$]/.test(ch)) {
      const start = i;
      while (i < len && /[A-Za-z0-9_$]/.test(sql[i])) i++;
      tokens.push({ type: 'word', value: sql.slice(start, i), start, end: i });
      continue;
    }
    i++;
  }
  return tokens;
}

/**
 * Splits a SQL script into individual statements, safely ignoring semicolons inside
 * quotes, comments, and `CREATE TRIGGER ... BEGIN ... END` compound blocks.
 */
export function splitSqlStatements(sql: string): SqlStatementSpan[] {
  const tokens = lexSql(sql);
  const spans: SqlStatementSpan[] = [];
  let stmtStart = 0;
  let beginEndDepth = 0;
  let inTriggerBlock = false;
  let prevWord = '';

  const pushSlice = (rawStart: number, rawEnd: number) => {
    const raw = sql.slice(rawStart, rawEnd);
    const trimmedStart = rawStart + (raw.length - raw.trimStart().length);
    const trimmed = raw.trim();
    if (!trimmed) return;
    // Skip pure-comment chunks (no executable words/tokens inside)
    const innerTokens = lexSql(trimmed);
    if (innerTokens.filter((t) => t.type === 'word').length === 0) return;
    spans.push({
      text: trimmed,
      start: trimmedStart,
      end: trimmedStart + trimmed.length,
    });
  };

  for (let idx = 0; idx < tokens.length; idx++) {
    const tok = tokens[idx];
    if (tok.type === 'word') {
      const upper = tok.value.toUpperCase();
      if (upper === 'TRIGGER' && (prevWord === 'CREATE' || prevWord === 'REPLACE')) {
        inTriggerBlock = true;
      } else if (upper === 'BEGIN' && inTriggerBlock) {
        beginEndDepth++;
      } else if (upper === 'CASE' && beginEndDepth > 0) {
        beginEndDepth++;
      } else if (upper === 'END' && beginEndDepth > 0) {
        beginEndDepth--;
        if (beginEndDepth === 0) inTriggerBlock = false;
      }
      prevWord = upper;
    } else if (tok.type === 'semi' && beginEndDepth === 0) {
      pushSlice(stmtStart, tok.start);
      stmtStart = tok.end;
      inTriggerBlock = false;
      prevWord = '';
    }
  }
  pushSlice(stmtStart, sql.length);
  return spans;
}

export function getStatementAtCursor(sql: string, offset: number): SqlStatementSpan | null {
  const stmts = splitSqlStatements(sql);
  if (stmts.length === 0) return null;
  for (const s of stmts) {
    if (offset >= s.start && offset <= s.end) return s;
  }
  // If cursor is right after a semicolon or whitespace between statements, pick closest preceding
  let preceding: SqlStatementSpan | null = null;
  for (const s of stmts) {
    if (s.end <= offset) preceding = s;
  }
  return preceding ?? stmts[0];
}

export function countPlaceholders(sql: string): number {
  return lexSql(sql).filter((t) => t.type === 'qmark').length;
}

export function isExplainStatement(sql: string): boolean {
  const words = lexSql(sql).filter((t) => t.type === 'word');
  return words.length > 0 && words[0].value.toUpperCase() === 'EXPLAIN';
}

export function isDdlStatement(sql: string): boolean {
  const words = lexSql(sql).filter((t) => t.type === 'word');
  if (words.length === 0) return false;
  const first = words[0].value.toUpperCase();
  return first === 'CREATE' || first === 'DROP' || first === 'ALTER' || first === 'TRUNCATE';
}

export function isWriteOrDdl(sql: string): boolean {
  const words = lexSql(sql).filter((t) => t.type === 'word');
  if (words.length === 0) return false;
  const first = words[0].value.toUpperCase();
  return (
    first === 'INSERT' ||
    first === 'UPDATE' ||
    first === 'DELETE' ||
    first === 'REPLACE' ||
    first === 'CREATE' ||
    first === 'DROP' ||
    first === 'ALTER' ||
    first === 'TRUNCATE'
  );
}

export function detectControlCommand(sql: string): ControlCommand {
  const words = lexSql(sql)
    .filter((t) => t.type === 'word')
    .map((t) => t.value);
  if (words.length === 0) return null;
  const upper = words.map((w) => w.toUpperCase());

  if (upper[0] === 'BEGIN' || (upper[0] === 'START' && upper[1] === 'TRANSACTION')) {
    const joined = upper.join(' ');
    return { kind: 'begin', readOnly: joined.includes('READ ONLY') };
  }
  if (upper[0] === 'COMMIT') {
    return { kind: 'commit' };
  }
  if (upper[0] === 'ROLLBACK') {
    if (upper[1] === 'TO') {
      const name = upper[2] === 'SAVEPOINT' ? words[3] : words[2];
      if (name) return { kind: 'rollback_to_savepoint', name };
    }
    return { kind: 'rollback' };
  }
  if (upper[0] === 'SAVEPOINT' && words[1]) {
    return { kind: 'savepoint', name: words[1] };
  }
  if (upper[0] === 'RELEASE' && upper[1] === 'SAVEPOINT' && words[2]) {
    return { kind: 'release_savepoint', name: words[2] };
  }
  return null;
}

export function serializeParamItem(item: QueryParamItem): unknown {
  const raw = item.value;
  switch (item.type) {
    case 'null':
      return null;
    case 'string':
      return raw;
    case 'boolean':
      return raw.trim().toLowerCase() === 'true' || raw.trim() === '1';
    case 'number': {
      const n = Number(raw.trim());
      if (Number.isNaN(n)) throw new Error(`Invalid number parameter: "${raw}"`);
      return n;
    }
    case 'json':
      return JSON.parse(raw);
    case 'hex': {
      const cleaned = raw.trim().replace(/^0x/i, '');
      if (!/^[0-9a-fA-F]*$/.test(cleaned) || cleaned.length % 2 !== 0) {
        throw new Error(`Invalid hex bytes parameter: "${raw}"`);
      }
      return { $smdb_hex: cleaned.toLowerCase() };
    }
    case 'auto':
    default: {
      const trimmed = raw.trim();
      if (trimmed === '' || trimmed.toLowerCase() === 'null') return null;
      if (trimmed.toLowerCase() === 'true') return true;
      if (trimmed.toLowerCase() === 'false') return false;
      if (/^-?\d+(\.\d+)?$/.test(trimmed)) {
        const n = Number(trimmed);
        if (Number.isSafeInteger(n) || trimmed.includes('.')) return n;
      }
      if (
        (trimmed.startsWith('{') && trimmed.endsWith('}')) ||
        (trimmed.startsWith('[') && trimmed.endsWith(']')) ||
        (trimmed.startsWith('"') && trimmed.endsWith('"'))
      ) {
        try {
          return JSON.parse(trimmed);
        } catch {
          return raw;
        }
      }
      return raw;
    }
  }
}
