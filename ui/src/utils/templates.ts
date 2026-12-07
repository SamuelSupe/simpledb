import type { SqlSnippet } from '../api/types';

export const SAMPLE_QUICKSTART_SQL = `-- SimpleDB Studio Quickstart: Relational + JSONB + Inverted Index
CREATE TABLE IF NOT EXISTS events (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  category VARCHAR(32) NOT NULL,
  score DOUBLE NOT NULL DEFAULT 0,
  payload JSON NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_events_payload ON events (payload) USING INVERTED;

INSERT INTO events (category, score, payload) VALUES
  ('order', 98.5, '{"user":{"name":"Alice","city":"Shanghai","tier":"vip"},"tags":["rust","oltp"],"amount":299.0}'),
  ('order', 87.0, '{"user":{"name":"Bob","city":"Tokyo","tier":"pro"},"tags":["cloud","s3"],"amount":128.5}'),
  ('signup', 92.3, '{"user":{"name":"Carol","city":"Shanghai","tier":"vip"},"tags":["rust","jsonb"],"amount":0}'),
  ('order', 76.4, '{"user":{"name":"Dave","city":"London","tier":"free"},"tags":["sql"],"amount":49.9}');

SELECT
  id,
  category,
  payload->>'$.user.name' AS user_name,
  payload->>'$.user.city' AS city,
  score,
  payload
FROM events
WHERE payload->>'$.user.city' = 'Shanghai'
ORDER BY score DESC;
`;

export const BUILTIN_TEMPLATES: SqlSnippet[] = [
  {
    id: 'builtin-quickstart',
    name: 'Quickstart: JSON + Inverted Index',
    description: 'Create table with JSON column, inverted index, insert rows & query',
    sql: SAMPLE_QUICKSTART_SQL,
    builtin: true,
  },
  {
    id: 'builtin-param-query',
    name: 'Parameterized Query (?)',
    description: 'Use ? placeholders with the Params binding drawer',
    sql: `SELECT id, category, payload->>'$.user.name' AS user_name, score\nFROM events\nWHERE category = ? AND score >= ?\nORDER BY score DESC;`,
    builtin: true,
  },
  {
    id: 'builtin-window',
    name: 'Window Functions & Ranking',
    description: 'ROW_NUMBER, running average & partition ranking',
    sql: `SELECT\n  id,\n  category,\n  score,\n  ROW_NUMBER() OVER (PARTITION BY category ORDER BY score DESC) AS rn,\n  ROUND(AVG(score) OVER (PARTITION BY category), 2) AS avg_score\nFROM events\nORDER BY category, rn;`,
    builtin: true,
  },
  {
    id: 'builtin-recursive-cte',
    name: 'Recursive CTE (Series Generator)',
    description: 'WITH RECURSIVE query without needing existing tables',
    sql: `WITH RECURSIVE seq(n) AS (\n  SELECT 1\n  UNION ALL\n  SELECT n + 1 FROM seq WHERE n < 10\n)\nSELECT n, n * n AS square FROM seq;`,
    builtin: true,
  },
  {
    id: 'builtin-json-schema',
    name: 'JSON Schema Validation',
    description: 'Validate JSON documents natively with JSON_SCHEMA_VALID',
    sql: `SELECT\n  JSON_SCHEMA_VALID(\n    '{"type":"object","required":["name","age"],"properties":{"name":{"type":"string","minLength":1},"age":{"type":"integer","minimum":0}}}',\n    '{"name":"Alice","age":30}'\n  ) AS is_valid,\n  JSON_SCHEMA_VALIDATION_REPORT(\n    '{"type":"object","required":["name","age"],"properties":{"age":{"type":"integer","minimum":0}}}',\n    '{"name":"Bob","age":-5}'\n  ) AS report;`,
    builtin: true,
  },
  {
    id: 'builtin-fk-check',
    name: 'Foreign Key + CHECK + Generated Col',
    description: 'Relational constraints with ON DELETE CASCADE and stored generated column',
    sql: `CREATE TABLE IF NOT EXISTS customers (\n  id BIGINT PRIMARY KEY,\n  email VARCHAR(128) COLLATE utf8mb4_general_ci NOT NULL,\n  UNIQUE KEY uk_email (email)\n);\n\nCREATE TABLE IF NOT EXISTS orders (\n  id BIGINT PRIMARY KEY,\n  customer_id BIGINT NOT NULL,\n  unit_price DECIMAL(10, 2) NOT NULL,\n  qty INT NOT NULL,\n  total DECIMAL(12, 2) GENERATED ALWAYS AS (unit_price * qty) STORED,\n  CONSTRAINT chk_qty CHECK (qty > 0),\n  INDEX idx_customer (customer_id),\n  CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers(id) ON DELETE CASCADE\n);`,
    builtin: true,
  },
];

export const SIMPLEDB_FUNCTIONS: { name: string; detail: string; info: string }[] = [
  { name: 'JSON_EXTRACT', detail: 'fn(doc, path)', info: 'Extract JSON value by path (or use ->)' },
  { name: 'JSON_UNQUOTE', detail: 'fn(val)', info: 'Unquote JSON string value (or use ->>)' },
  { name: 'JSON_OBJECT', detail: 'fn(k1, v1, ...)', info: 'Construct JSON object' },
  { name: 'JSON_ARRAY', detail: 'fn(v1, v2, ...)', info: 'Construct JSON array' },
  { name: 'JSON_SET', detail: 'fn(doc, path, val)', info: 'Insert or update value at JSON path' },
  { name: 'JSON_INSERT', detail: 'fn(doc, path, val)', info: 'Insert value if path does not exist' },
  { name: 'JSON_REPLACE', detail: 'fn(doc, path, val)', info: 'Replace value if path exists' },
  { name: 'JSON_REMOVE', detail: 'fn(doc, path, ...)', info: 'Remove keys from JSON document' },
  { name: 'JSON_ARRAY_APPEND', detail: 'fn(doc, path, val)', info: 'Append value to JSON array' },
  { name: 'JSON_MERGE_PATCH', detail: 'fn(doc1, doc2)', info: 'RFC 7396 JSON Merge Patch' },
  { name: 'JSON_CONTAINS', detail: 'fn(target, candidate[, path])', info: 'Test JSON containment' },
  { name: 'JSON_CONTAINS_PATH', detail: 'fn(doc, one_or_all, path...)', info: 'Check JSON path existence' },
  { name: 'JSON_OVERLAPS', detail: 'fn(doc1, doc2)', info: 'Check if two JSON docs share elements' },
  { name: 'JSON_TYPE', detail: 'fn(doc)', info: 'Return JSON value type name' },
  { name: 'JSON_LENGTH', detail: 'fn(doc[, path])', info: 'Return JSON array/object length' },
  { name: 'JSON_KEYS', detail: 'fn(doc[, path])', info: 'Return top-level JSON object keys' },
  { name: 'JSON_DEPTH', detail: 'fn(doc)', info: 'Return max nesting depth of JSON' },
  { name: 'JSON_VALID', detail: 'fn(val)', info: 'Check if value is valid JSON' },
  { name: 'JSON_SCHEMA_VALID', detail: 'fn(schema, doc)', info: 'Validate JSON against Draft-04/07/2020-12 Schema' },
  { name: 'JSON_SCHEMA_VALIDATION_REPORT', detail: 'fn(schema, doc)', info: 'Detailed JSON Schema validation report' },
  { name: 'COALESCE', detail: 'fn(a, b, ...)', info: 'Return first non-NULL value' },
  { name: 'IFNULL', detail: 'fn(a, b)', info: 'Return b if a is NULL' },
  { name: 'NULLIF', detail: 'fn(a, b)', info: 'Return NULL if a = b' },
  { name: 'IF', detail: 'fn(cond, t, f)', info: 'Conditional expression' },
  { name: 'CONCAT', detail: 'fn(s1, s2, ...)', info: 'Concatenate strings' },
  { name: 'CONCAT_WS', detail: 'fn(sep, s1, ...)', info: 'Concatenate strings with separator' },
  { name: 'LENGTH', detail: 'fn(str)', info: 'String character length' },
  { name: 'LOWER', detail: 'fn(str)', info: 'Convert to lowercase' },
  { name: 'UPPER', detail: 'fn(str)', info: 'Convert to uppercase' },
  { name: 'TRIM', detail: 'fn(str)', info: 'Trim leading/trailing whitespace' },
  { name: 'SUBSTRING', detail: 'fn(str, pos[, len])', info: 'Extract substring (1-based)' },
  { name: 'ROUND', detail: 'fn(x[, d])', info: 'Round numeric value' },
  { name: 'ABS', detail: 'fn(x)', info: 'Absolute value' },
  { name: 'FLOOR', detail: 'fn(x)', info: 'Floor integer' },
  { name: 'CEIL', detail: 'fn(x)', info: 'Ceiling integer' },
  { name: 'GREATEST', detail: 'fn(a, b, ...)', info: 'Largest argument' },
  { name: 'LEAST', detail: 'fn(a, b, ...)', info: 'Smallest argument' },
  { name: 'NOW', detail: 'fn()', info: 'Current UTC timestamp' },
  { name: 'UNIX_TIMESTAMP', detail: 'fn()', info: 'Current Unix epoch seconds' },
  { name: 'COUNT', detail: 'agg(expr)', info: 'Count rows or non-NULL values' },
  { name: 'SUM', detail: 'agg(expr)', info: 'Sum numeric values' },
  { name: 'AVG', detail: 'agg(expr)', info: 'Average numeric values' },
  { name: 'MIN', detail: 'agg(expr)', info: 'Minimum value' },
  { name: 'MAX', detail: 'agg(expr)', info: 'Maximum value' },
  { name: 'ROW_NUMBER', detail: 'win()', info: 'Window row number' },
  { name: 'RANK', detail: 'win()', info: 'Window rank with gaps' },
  { name: 'DENSE_RANK', detail: 'win()', info: 'Window dense rank' },
  { name: 'LAG', detail: 'win(expr[, offset[, default]])', info: 'Previous row value in window' },
  { name: 'LEAD', detail: 'win(expr[, offset[, default]])', info: 'Next row value in window' },
];
