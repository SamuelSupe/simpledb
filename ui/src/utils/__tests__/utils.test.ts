import { describe, expect, it } from 'vitest';
import {
  countPlaceholders,
  detectControlCommand,
  getStatementAtCursor,
  isDdlStatement,
  serializeParamItem,
  splitSqlStatements,
} from '../sqlParser';
import { toCsv, toJson, toJsonl, toMarkdownTable, toSqlInsert } from '../export';
import { parseExplainPayload } from '../explain';
import { formatSql } from '../sqlFormat';
import { visibleResultRows } from '../resultRows';

describe('query results', () => {
  it('keeps the inspected row through filtering and sorting without changing the original result', () => {
    const rows = [['Bob', 87], ['Alice', 98], ['Carol', 92]];
    const inspected = rows[2];
    const sorted = visibleResultRows(rows, ' O ', 1, 'desc');
    expect(sorted).toEqual([['Carol', 92], ['Bob', 87]]);
    expect(sorted[0]).toBe(inspected);
    expect(visibleResultRows(rows, 'Bob', 1, 'desc')).not.toContain(inspected);
    expect(rows.map(([name]) => name)).toEqual(['Bob', 'Alice', 'Carol']);
  });

  it('orders adjacent 64-bit decimal strings without rounding them to the same value', () => {
    const rows = [['18446744073709551615'], ['18446744073709551614'], [null]];
    expect(visibleResultRows(rows, '', 0, 'asc')).toEqual([[null], ['18446744073709551614'], ['18446744073709551615']]);
  });
});

describe('sqlParser', () => {
  it('splits multi-statement SQL while ignoring quotes and comments', () => {
    const sql = `
      -- comment with ; inside
      CREATE TABLE kv (id BIGINT PRIMARY KEY, note VARCHAR(64));
      INSERT INTO kv VALUES (1, 'hello; world'); /* block ; comment */
      SELECT * FROM kv WHERE note = "a;b";
    `;
    const stmts = splitSqlStatements(sql);
    expect(stmts).toHaveLength(3);
    expect(stmts[0].text).toContain('CREATE TABLE kv');
    expect(stmts[1].text).toContain("'hello; world'");
    expect(stmts[2].text).toContain('SELECT * FROM kv');
  });

  it('keeps CREATE TRIGGER BEGIN ... END intact', () => {
    const sql = `
      CREATE TRIGGER trg_audit AFTER INSERT ON orders FOR EACH ROW
      BEGIN
        INSERT INTO audit_log(msg) VALUES ('inserted');
        UPDATE stats SET cnt = cnt + 1;
      END;
      SELECT * FROM orders;
    `;
    const stmts = splitSqlStatements(sql);
    expect(stmts).toHaveLength(2);
    expect(stmts[0].text).toContain('END');
    expect(stmts[1].text).toBe('SELECT * FROM orders');

    const caseTrigger = `
      CREATE TRIGGER trg_case AFTER INSERT ON orders FOR EACH ROW
      BEGIN
        INSERT INTO audit_log(msg) VALUES (CASE WHEN NEW.id > 0 THEN 'pos' ELSE 'neg' END);
      END;
      SELECT 2;
    `;
    const caseStmts = splitSqlStatements(caseTrigger);
    expect(caseStmts).toHaveLength(2);
    expect(caseStmts[0].text).toContain('CASE WHEN');
    expect(caseStmts[1].text).toBe('SELECT 2');
  });

  it('finds active statement at cursor', () => {
    const sql = 'SELECT 1;\nSELECT 2;\nSELECT 3;';
    const secondIdx = sql.indexOf('SELECT 2') + 3;
    const stmt = getStatementAtCursor(sql, secondIdx);
    expect(stmt?.text).toBe('SELECT 2');
  });

  it('counts ? placeholders outside literals and comments', () => {
    const sql = `SELECT * FROM ev WHERE city = ? AND note != '?' /* ? */ -- ?\n AND score >= ?`;
    expect(countPlaceholders(sql)).toBe(2);
  });

  it('detects transaction control commands and DDL', () => {
    expect(detectControlCommand('BEGIN')).toEqual({ kind: 'begin', readOnly: false });
    expect(detectControlCommand('START TRANSACTION READ ONLY')).toEqual({ kind: 'begin', readOnly: true });
    expect(detectControlCommand('COMMIT;')).toEqual({ kind: 'commit' });
    expect(detectControlCommand('ROLLBACK')).toEqual({ kind: 'rollback' });
    expect(detectControlCommand('SAVEPOINT sp1')).toEqual({ kind: 'savepoint', name: 'sp1' });
    expect(detectControlCommand('ROLLBACK TO SAVEPOINT sp1')).toEqual({ kind: 'rollback_to_savepoint', name: 'sp1' });
    expect(detectControlCommand('RELEASE SAVEPOINT sp1')).toEqual({ kind: 'release_savepoint', name: 'sp1' });
    expect(isDdlStatement('CREATE TABLE t (id INT)')).toBe(true);
    expect(isDdlStatement('SELECT 1')).toBe(false);
  });

  it('serializes typed parameters into SimpleDB Datum JSON', () => {
    expect(serializeParamItem({ type: 'null', value: '' })).toBeNull();
    expect(serializeParamItem({ type: 'number', value: '42.5' })).toBe(42.5);
    expect(serializeParamItem({ type: 'boolean', value: 'true' })).toBe(true);
    expect(serializeParamItem({ type: 'string', value: '123' })).toBe('123');
    expect(serializeParamItem({ type: 'json', value: '{"a":1}' })).toEqual({ a: 1 });
    expect(serializeParamItem({ type: 'hex', value: '0xDEADBEEF' })).toEqual({ $smdb_hex: 'deadbeef' });
    expect(serializeParamItem({ type: 'auto', value: '100' })).toBe(100);
    expect(serializeParamItem({ type: 'auto', value: 'Shanghai' })).toBe('Shanghai');
  });
});

describe('export utilities', () => {
  const cols = [
    { name: 'id', type: 'BIGINT' },
    { name: 'name', type: 'VARCHAR' },
    { name: 'meta', type: 'JSON' },
  ];
  const rows = [
    [1, 'Alice, "VIP"', { city: 'Shanghai' }],
    [2, null, [1, 2]],
  ];

  it('formats CSV with RFC4180 escaping', () => {
    const csv = toCsv(cols, rows, false);
    expect(csv).toContain('id,name,meta');
    expect(csv).toContain('1,"Alice, ""VIP""","{""city"":""Shanghai""}"');
    expect(csv).toContain('2,,');
  });

  it('formats JSON, JSONL, SQL INSERT, and Markdown', () => {
    const json = JSON.parse(toJson(cols, rows));
    expect(json).toHaveLength(2);
    expect(json[0].meta.city).toBe('Shanghai');
    expect(toJsonl(cols, rows).split('\n')).toHaveLength(2);
    expect(toSqlInsert('users', cols, rows)).toContain("INSERT INTO `users` (`id`, `name`, `meta`) VALUES (1, 'Alice, \"VIP\"', '{\"city\":\"Shanghai\"}');");
    expect(toSqlInsert('users', [{ name: 's', type: 'VARCHAR' }], [['a\\b\nc']])).toBe("INSERT INTO `users` (`s`) VALUES ('a\\\\b\\nc');");
    expect(toMarkdownTable(cols, rows)).toContain('| *NULL* |');
  });
});

describe('explain parser & formatter', () => {
  it('parses EXPLAIN FORMAT=JSON output into steps', () => {
    const payload = {
      query_block: {
        select_type: 'SIMPLE',
        table: 'events',
        access_type: 'index_merge',
        possible_keys: ['PRIMARY', 'idx_ev'],
        key: 'idx_ev',
        plan: 'InvertedIndexScan(events) -> Filter -> Sort -> Limit',
        ctes: [],
        has_window: false,
        has_aggregate: false,
        has_sort: true,
        has_limit: true,
        pruned_blobs: 1,
        extra: 'Using inverted index; Pruned blobs=1',
      },
    };
    const plan = parseExplainPayload([[payload]]);
    expect(plan).not.toBeNull();
    expect(plan!.accessRisk).toBe('good');
    expect(plan!.steps.map((s) => s.op)).toEqual(['InvertedIndexScan', 'Filter', 'Sort', 'Limit']);
    expect(plan!.prunedBlobs).toBe(1);
  });

  it('formats SQL while preserving quoted strings', () => {
    const formatted = formatSql("select id, 'from where' from events where id = 1 order by id desc");
    expect(formatted).toContain('SELECT id, \'from where\'\nFROM events\nWHERE id = 1\nORDER BY id DESC');
  });
});
