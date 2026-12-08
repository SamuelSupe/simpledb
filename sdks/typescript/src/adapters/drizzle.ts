import type { QueryOptions, SimpleDbClient, SqlParam, Statement } from "../index.ts";

export type DrizzleMethod = "all" | "execute";

export interface DrizzleProxyResult {
  rows: unknown[][];
}

export type DrizzleRemoteCallback = (
  sql: string,
  params: unknown[],
  method: DrizzleMethod,
) => Promise<DrizzleProxyResult>;

export type DrizzleBatchCallback = (
  queries: Array<{ sql: string; params: unknown[]; method: DrizzleMethod }>,
) => Promise<DrizzleProxyResult[]>;

export interface DrizzleSimpleDbProxy {
  /** Pass directly as the first argument to Drizzle's `drizzle(proxy.query, proxy.batch, { schema })` (`drizzle-orm/mysql-proxy`). */
  query: DrizzleRemoteCallback;
  /** Atomic 1-RTT batch callback using `/v1/tx/batch` when writes are present or `/v1/query/batch` for read-only batches. */
  batch: DrizzleBatchCallback;
}

function stripLeadingSqlNoise(sql: string): string {
  let s = sql;
  while (true) {
    s = s.trimStart();
    if (s.startsWith("--")) {
      const nl = s.indexOf("\n");
      s = nl === -1 ? "" : s.slice(nl + 1);
    } else if (s.startsWith("#")) {
      const nl = s.indexOf("\n");
      s = nl === -1 ? "" : s.slice(nl + 1);
    } else if (s.startsWith("/*")) {
      const end = s.indexOf("*/", 2);
      s = end === -1 ? "" : s.slice(end + 2);
    } else if (s.startsWith("(")) {
      s = s.slice(1);
    } else {
      return s;
    }
  }
}

function isWriteMethodOrSql(sql: string, method: DrizzleMethod): boolean {
  if (method === "execute") return true;
  const trimmed = stripLeadingSqlNoise(sql);
  const first = trimmed.split(/\s+/, 1)[0]?.replace(/;+$/, "").toUpperCase() ?? "";
  if (first === "SELECT" || first === "SHOW" || first === "DESCRIBE" || first === "DESC" || first === "EXPLAIN") {
    const upper = trimmed.toUpperCase();
    return upper.includes("FOR UPDATE") || upper.includes("FOR SHARE") || upper.includes("LOCK IN SHARE MODE");
  }
  if (first === "WITH") {
    const upper = trimmed.toUpperCase();
    return (
      upper.includes("INSERT") ||
      upper.includes("UPDATE") ||
      upper.includes("DELETE") ||
      upper.includes("REPLACE") ||
      upper.includes("FOR UPDATE") ||
      upper.includes("FOR SHARE") ||
      upper.includes("LOCK IN SHARE MODE")
    );
  }
  return first.length > 0;
}

/**
 * Creates a Drizzle ORM `mysql-proxy` HTTP adapter backed by `SimpleDbClient`.
 *
 * Example:
 * ```ts
 * import { drizzle } from "drizzle-orm/mysql-proxy";
 * const proxy = createDrizzleProxy(client);
 * const db = drizzle(proxy.query, proxy.batch);
 * ```
 */
export function createDrizzleProxy(client: SimpleDbClient, defaultOpts?: QueryOptions): DrizzleSimpleDbProxy {
  const query: DrizzleRemoteCallback = async (sql, params, _method) => {
    const res = await client.query(sql, (params ?? []) as SqlParam[], defaultOpts);
    return { rows: res.rows };
  };

  const batch: DrizzleBatchCallback = async (queries) => {
    if (queries.length === 0) return [];
    const stmts: Statement[] = queries.map((q) => ({
      sql: q.sql,
      params: (q.params ?? []) as SqlParam[],
    }));
    const hasWrite = queries.some((q) => isWriteMethodOrSql(q.sql, q.method));
    if (hasWrite) {
      const res = await client.txBatch(stmts, { database: defaultOpts?.database, durability: defaultOpts?.durability });
      return res.results.map((r) => ({ rows: r.rows }));
    }
    const res = await client.queryBatch(stmts, defaultOpts);
    return res.results.map((r) => ({ rows: r.rows }));
  };

  return { query, batch };
}
