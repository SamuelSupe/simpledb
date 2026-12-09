import type { ColumnMeta, QueryOptions, SimpleDbClient, SimpleDbTransaction, SqlParam } from "../index.ts";

/** Prisma Driver Adapter `ColumnType` numeric enum values (mirrors `@prisma/driver-adapter-utils`). */
export const PrismaColumnType = {
  Int32: 0,
  Int64: 1,
  Float: 2,
  Double: 3,
  Numeric: 4,
  Boolean: 5,
  Character: 6,
  Text: 7,
  Date: 8,
  Time: 9,
  DateTime: 10,
  Json: 11,
  Bytes: 13,
} as const;

export type PrismaColumnTypeValue = (typeof PrismaColumnType)[keyof typeof PrismaColumnType];

export interface PrismaQuery {
  sql: string;
  args: unknown[];
}

export interface PrismaResultSet {
  columnTypes: PrismaColumnTypeValue[];
  columnNames: string[];
  rows: unknown[][];
  lastInsertId?: string;
}

export type PrismaResult<T> =
  | { ok: true; value: T }
  | { ok: false; error: { kind: "GenericJs"; id: number } | { kind: "Mysql"; code: number; message: string; state: string } };

export interface PrismaTransaction {
  readonly provider: "mysql";
  readonly adapterName: string;
  readonly options: { usePhantomQuery: boolean };
  queryRaw(query: PrismaQuery): Promise<PrismaResult<PrismaResultSet>>;
  executeRaw(query: PrismaQuery): Promise<PrismaResult<number>>;
  commit(): Promise<PrismaResult<void>>;
  rollback(): Promise<PrismaResult<void>>;
}

export type PrismaIsolationLevel =
  | "READ UNCOMMITTED"
  | "READ COMMITTED"
  | "REPEATABLE READ"
  | "SNAPSHOT"
  | "SERIALIZABLE"
  | (string & {});

export interface PrismaDriverAdapter {
  readonly provider: "mysql";
  readonly adapterName: string;
  queryRaw(query: PrismaQuery): Promise<PrismaResult<PrismaResultSet>>;
  executeRaw(query: PrismaQuery): Promise<PrismaResult<number>>;
  startTransaction(isolationLevel?: PrismaIsolationLevel): Promise<PrismaResult<PrismaTransaction>>;
}

function mapColumnType(col: ColumnMeta, colIdx: number, rows: unknown[][]): PrismaColumnTypeValue {
  const dt = String(col.type ?? col.data_type ?? "").toUpperCase();
  if (dt.includes("BIGINT")) return PrismaColumnType.Int64;
  if (dt.includes("INT")) return PrismaColumnType.Int32;
  if (dt.includes("FLOAT")) return PrismaColumnType.Float;
  if (dt.includes("DOUBLE")) return PrismaColumnType.Double;
  if (dt.includes("DECIMAL") || dt.includes("NUMERIC")) return PrismaColumnType.Numeric;
  if (dt.includes("BOOL")) return PrismaColumnType.Boolean;
  if (dt.includes("DATETIME") || dt.includes("TIMESTAMP")) return PrismaColumnType.DateTime;
  if (dt === "DATE") return PrismaColumnType.Date;
  if (dt.includes("JSON")) return PrismaColumnType.Json;
  if (dt.includes("BLOB") || dt.includes("BINARY")) return PrismaColumnType.Bytes;
  if (dt === "ANY" || dt === "") {
    for (const r of rows) {
      const v = r[colIdx];
      if (v === null || v === undefined) continue;
      if (typeof v === "boolean") return PrismaColumnType.Boolean;
      if (typeof v === "bigint") return PrismaColumnType.Int64;
      if (typeof v === "number") {
        if (!Number.isInteger(v)) return PrismaColumnType.Double;
        return v >= -2147483648 && v <= 2147483647 ? PrismaColumnType.Int32 : PrismaColumnType.Int64;
      }
      if (typeof v === "object") return PrismaColumnType.Json;
      break;
    }
  }
  return PrismaColumnType.Text;
}

function toPrismaError<T>(err: unknown): PrismaResult<T> {
  if (err && typeof err === "object" && "code" in err && "sqlState" in err) {
    const se = err as { code: number; sqlState: string; message: string };
    return { ok: false, error: { kind: "Mysql", code: se.code, message: se.message, state: se.sqlState } };
  }
  return { ok: false, error: { kind: "Mysql", code: 1105, message: String(err), state: "HY000" } };
}

function decodeHexBytes(v: unknown): unknown {
  if (v === null || v === undefined || v instanceof Uint8Array) return v;
  if (typeof v === "string" && v.length % 2 === 0 && /^[0-9a-fA-F]*$/.test(v)) {
    const out = new Uint8Array(v.length / 2);
    for (let i = 0; i < out.length; i++) {
      out[i] = parseInt(v.slice(i * 2, i * 2 + 2), 16);
    }
    return out;
  }
  return v;
}

function mapIsolationLevel(level?: string): "read_committed" | "repeatable_read" | "strict_snapshot" {
  const u = (level ?? "").trim().toUpperCase().replace(/_/g, " ");
  if (u === "READ COMMITTED" || u === "READ UNCOMMITTED") return "read_committed";
  if (u === "SERIALIZABLE" || u === "STRICT SNAPSHOT") return "strict_snapshot";
  return "repeatable_read";
}

function sanitizePrismaValue(v: unknown): unknown {
  if (typeof v === "bigint") return v.toString();
  if (Array.isArray(v)) return v.map(sanitizePrismaValue);
  if (v && typeof v === "object" && !(v instanceof Uint8Array)) {
    const proto = Object.getPrototypeOf(v);
    if (proto === Object.prototype || proto === null) {
      const out: Record<string, unknown> = {};
      for (const [k, val] of Object.entries(v as Record<string, unknown>)) {
        out[k] = sanitizePrismaValue(val);
      }
      return out;
    }
  }
  return v;
}

function toResultSet(columns: ColumnMeta[], rows: unknown[][], lastInsertId: number | null): PrismaResultSet {
  const columnTypes = columns.map((c, idx) => mapColumnType(c, idx, rows));
  const normalizedRows = rows.map((r) =>
    r.map((v, idx) => (columnTypes[idx] === PrismaColumnType.Bytes ? decodeHexBytes(v) : sanitizePrismaValue(v))),
  );
  const rs: PrismaResultSet = {
    columnNames: columns.map((c) => c.name),
    columnTypes,
    rows: normalizedRows,
  };
  if (lastInsertId !== null && lastInsertId !== undefined) {
    rs.lastInsertId = String(lastInsertId);
  }
  return rs;
}

/**
 * Creates a Prisma 5/6 Driver Adapter (`provider: "mysql"`) backed by `SimpleDbClient`.
 */
export function createPrismaAdapter(client: SimpleDbClient, defaultOpts?: QueryOptions): PrismaDriverAdapter {
  const adapterName = "@simpledb/prisma-adapter";

  return {
    provider: "mysql",
    adapterName,

    async queryRaw(query: PrismaQuery): Promise<PrismaResult<PrismaResultSet>> {
      try {
        const res = await client.query(query.sql, (query.args ?? []) as SqlParam[], defaultOpts);
        return { ok: true, value: toResultSet(res.columns, res.rows, res.last_insert_id) };
      } catch (err) {
        return toPrismaError(err);
      }
    },

    async executeRaw(query: PrismaQuery): Promise<PrismaResult<number>> {
      try {
        const res = await client.query(query.sql, (query.args ?? []) as SqlParam[], defaultOpts);
        return { ok: true, value: res.rows_affected };
      } catch (err) {
        return toPrismaError(err);
      }
    },

    async startTransaction(isolationLevel?: PrismaIsolationLevel): Promise<PrismaResult<PrismaTransaction>> {
      try {
        const tx: SimpleDbTransaction = await client.beginTx({
          database: defaultOpts?.database,
          isolation: mapIsolationLevel(isolationLevel),
          durability: defaultOpts?.durability,
        });
        const ptx: PrismaTransaction = {
          provider: "mysql",
          adapterName,
          options: { usePhantomQuery: true },
          async queryRaw(q) {
            try {
              const r = await tx.query(q.sql, (q.args ?? []) as SqlParam[], defaultOpts);
              return { ok: true, value: toResultSet(r.columns, r.rows, r.last_insert_id) };
            } catch (err) {
              return toPrismaError(err);
            }
          },
          async executeRaw(q) {
            try {
              const r = await tx.query(q.sql, (q.args ?? []) as SqlParam[], defaultOpts);
              return { ok: true, value: r.rows_affected };
            } catch (err) {
              return toPrismaError(err);
            }
          },
          async commit() {
            try {
              await tx.commit();
              return { ok: true, value: undefined };
            } catch (err) {
              await tx.rollback().catch(() => {});
              return toPrismaError(err);
            }
          },
          async rollback() {
            try {
              await tx.rollback();
              return { ok: true, value: undefined };
            } catch (err) {
              return toPrismaError(err);
            }
          },
        };
        return { ok: true, value: ptx };
      } catch (err) {
        return toPrismaError(err);
      }
    },
  };
}
