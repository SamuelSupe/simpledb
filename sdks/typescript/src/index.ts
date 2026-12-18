export type Durability = "sync" | "async";
export type ReadPreference = "auto" | "primary" | "replica" | "replica_prefer";
export type IsolationLevel = "read_committed" | "repeatable_read" | "strict_snapshot";
export type NodeRole = "primary" | "replica" | "router";

export type SqlParam = string | number | bigint | boolean | null | Date | Uint8Array | Record<string, unknown> | unknown[];

export interface ColumnMeta {
  name: string;
  /** Wire-format column type string (e.g. `"INT"`, `"VARCHAR(64)"`). */
  type?: unknown;
  /** Legacy alias kept for backwards compatibility. */
  data_type?: unknown;
  nullable?: boolean;
}

export interface Statement {
  sql: string;
  params?: SqlParam[];
}

export interface QueryResult {
  columns: ColumnMeta[];
  rows: unknown[][];
  rows_affected: number;
  last_insert_id: number | null;
  lsn: number | bigint;
  node_role: NodeRole;
  execution_ms: number;
  new_database?: string;
  results?: QueryResult[];
}

export interface QueryBatchResult {
  results: QueryResult[];
  lsn: number | bigint;
  node_role: NodeRole;
  duration_ms: number;
}

export interface BatchTxResult {
  results: QueryResult[];
  commit_lsn: number | bigint;
  duration_ms: number;
}

export interface StreamHeader {
  columns: ColumnMeta[];
  lsn: number | bigint;
  node_role: NodeRole;
  rows_affected: number;
}

export interface RetryPolicy {
  maxRetries?: number;
  baseBackoffMs?: number;
  maxBackoffMs?: number;
}

export interface SimpleDbClientOptions {
  url: string;
  tenant?: string;
  database?: string;
  apiKey?: string;
  adminToken?: string;
  durability?: Durability;
  readPreference?: ReadPreference;
  retry?: RetryPolicy;
  timeoutMs?: number;
  fetch?: typeof globalThis.fetch;
}

export interface QueryOptions {
  database?: string;
  durability?: Durability;
  readPreference?: ReadPreference;
  minLsn?: number | bigint;
  asOfLsn?: number | bigint;
  idempotencyKey?: string;
}

export interface TxOptions {
  database?: string;
  isolation?: IsolationLevel;
  readOnly?: boolean;
  durability?: Durability;
}

interface ErrorEnvelope {
  error?: {
    code?: number;
    sql_state?: string;
    message?: string;
    retryable?: boolean;
    statement_index?: number;
  };
}

export class SimpleDbError extends Error {
  readonly httpStatus: number;
  readonly code: number;
  readonly sqlState: string;
  readonly retryable: boolean;
  readonly statementIndex?: number;

  constructor(httpStatus: number, code: number, sqlState: string, message: string, retryable: boolean, statementIndex?: number) {
    super(`SimpleDB error (HTTP ${httpStatus}, code=${code}, sql_state=${sqlState}): ${message}`);
    this.name = "SimpleDbError";
    this.httpStatus = httpStatus;
    this.code = code;
    this.sqlState = sqlState;
    this.retryable = retryable;
    this.statementIndex = statementIndex;
  }
}

export function stripLeadingSqlNoise(sql: string): string {
  let s = sql;
  while (true) {
    s = s.trimStart();
    if (s.startsWith("--") && (s.length === 2 || s.charCodeAt(2) <= 32)) {
      const nl = s.indexOf("\n");
      s = nl === -1 ? "" : s.slice(nl + 1);
    } else if (s.startsWith("#")) {
      const nl = s.indexOf("\n");
      s = nl === -1 ? "" : s.slice(nl + 1);
    } else if (s.startsWith("/*!")) {
      let i = 3;
      while (i < s.length && i < 9 && s.charCodeAt(i) >= 48 && s.charCodeAt(i) <= 57) i++;
      s = s.slice(i);
    } else if (s.startsWith("/*")) {
      const end = s.indexOf("*/", 2);
      s = end === -1 ? "" : s.slice(end + 2);
    } else if (s.startsWith("*/")) {
      s = s.slice(2);
    } else if (s.startsWith("(")) {
      s = s.slice(1);
    } else {
      return s;
    }
  }
}

export function looksLikeWrite(sql: string): boolean {
  const trimmed = stripLeadingSqlNoise(sql);
  if (!trimmed) return false;
  const first = (/^[A-Za-z0-9_]+/.exec(trimmed)?.[0] ?? "").toUpperCase();
  if (first === "SELECT" || first === "SHOW" || first === "DESCRIBE" || first === "DESC" || first === "EXPLAIN") {
    const upper = trimmed.replace(/\s+/g, " ").toUpperCase();
    return upper.includes("FOR UPDATE") || upper.includes("FOR SHARE") || upper.includes("LOCK IN SHARE MODE");
  }
  if (first === "WITH") {
    const upper = trimmed.replace(/\s+/g, " ").toUpperCase();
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
  return true;
}

function validateSavepointName(name: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]{0,127}$/.test(name)) {
    throw new Error(`Invalid savepoint identifier: ${name}`);
  }
  return name;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function randomUuid(): string {
  if (typeof globalThis.crypto?.randomUUID === "function") {
    return globalThis.crypto.randomUUID();
  }
  return `${Date.now().toString(16)}-${Math.random().toString(16).slice(2)}-${Math.random().toString(16).slice(2)}`;
}

const I64_MIN_BIGINT = -9223372036854775808n;
const I64_MAX_BIGINT = 9223372036854775807n;
const SAFE_INT_MIN_BIGINT = BigInt(Number.MIN_SAFE_INTEGER);
const SAFE_INT_MAX_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);

function parseJsonPreservingBigInts<T>(text: string): T {
  if (!/\d{16}/.test(text)) {
    return JSON.parse(text) as T;
  }
  let sentinel = "__SMDB_BI_";
  while (text.includes(sentinel)) sentinel += "_";
  sentinel += ":";
  let out = "";
  let i = 0;
  let last = 0;
  let replaced = false;
  const n = text.length;
  while (i < n) {
    const ch = text.charCodeAt(i);
    if (ch === 34) {
      i++;
      while (i < n) {
        const c = text.charCodeAt(i);
        if (c === 92) {
          i += 2;
          continue;
        }
        if (c === 34) {
          i++;
          break;
        }
        i++;
      }
      continue;
    }
    if (ch === 45 || (ch >= 48 && ch <= 57)) {
      const start = i;
      if (ch === 45) i++;
      const digitsStart = i;
      while (i < n) {
        const d = text.charCodeAt(i);
        if (d < 48 || d > 57) break;
        i++;
      }
      const digitLen = i - digitsStart;
      const nextCh = i < n ? text.charCodeAt(i) : 0;
      const isFloat = nextCh === 46 || nextCh === 101 || nextCh === 69;
      if (isFloat) {
        while (i < n) {
          const fc = text.charCodeAt(i);
          if ((fc >= 48 && fc <= 57) || fc === 46 || fc === 101 || fc === 69 || fc === 43 || fc === 45) i++;
          else break;
        }
        continue;
      }
      if (digitLen >= 16) {
        const raw = text.slice(start, i);
        const bi = BigInt(raw);
        if (bi < SAFE_INT_MIN_BIGINT || bi > SAFE_INT_MAX_BIGINT) {
          out += text.slice(last, start) + `"${sentinel}${raw}"`;
          last = i;
          replaced = true;
        }
      }
      continue;
    }
    i++;
  }
  if (!replaced) return JSON.parse(text) as T;
  out += text.slice(last);
  return JSON.parse(out, (_k, v) =>
    typeof v === "string" && v.startsWith(sentinel) ? BigInt(v.slice(sentinel.length)) : v,
  ) as T;
}

function normalizeNestedJson(v: unknown): unknown {
  if (typeof v === "number" && !Number.isFinite(v)) {
    throw new TypeError(`Non-finite number (${String(v)}) is not valid JSON`);
  }
  if (v instanceof Uint8Array) {
    let hex = "";
    for (let i = 0; i < v.length; i++) hex += v[i].toString(16).padStart(2, "0");
    return hex;
  }
  if (v instanceof Date) {
    return v.toISOString();
  }
  if (typeof v === "bigint") {
    const n = Number(v);
    return Number.isSafeInteger(n) ? n : v.toString();
  }
  if (Array.isArray(v)) return v.map(normalizeNestedJson);
  if (v && typeof v === "object") {
    const proto = Object.getPrototypeOf(v);
    if (proto === Object.prototype || proto === null) {
      const out: Record<string, unknown> = {};
      for (const [k, val] of Object.entries(v as Record<string, unknown>)) {
        if (val !== undefined) out[k] = normalizeNestedJson(val);
      }
      return out;
    }
  }
  return v;
}

function isSingleSentinelObject(v: unknown): boolean {
  if (!v || typeof v !== "object" || Array.isArray(v)) return false;
  const rec = v as Record<string, unknown>;
  let count = 0;
  let onlyKey = "";
  for (const k of Object.keys(rec)) {
    const val = rec[k];
    if (val === undefined || typeof val === "function" || typeof val === "symbol") continue;
    count++;
    if (count > 1) return false;
    onlyKey = k;
  }
  return count === 1 && onlyKey.startsWith("$smdb_");
}

function normalizeSqlParam(v: unknown): unknown {
  if (typeof v === "number" && !Number.isFinite(v)) {
    throw new TypeError(`Non-finite number (${String(v)}) is not a valid SimpleDB parameter`);
  }
  if (v instanceof Uint8Array) {
    let hex = "";
    for (let i = 0; i < v.length; i++) hex += v[i].toString(16).padStart(2, "0");
    return { $smdb_hex: hex };
  }
  if (v instanceof Date) {
    return { $smdb_timestamp: v.toISOString() };
  }
  if (typeof v === "bigint") {
    const n = Number(v);
    if (Number.isSafeInteger(n)) return n;
    if (v >= I64_MIN_BIGINT && v <= I64_MAX_BIGINT) return { $smdb_i64: v.toString() };
    return { $smdb_decimal: v.toString() };
  }
  const normalized = normalizeNestedJson(v);
  if (normalized && typeof normalized === "object" && !Array.isArray(normalized)) {
    const maybeToJson = (normalized as { toJSON?: unknown }).toJSON;
    if (typeof maybeToJson === "function") {
      const jsonVal = (maybeToJson as () => unknown).call(normalized);
      if (isSingleSentinelObject(jsonVal)) {
        return { $smdb_json: normalizeNestedJson(jsonVal) };
      }
      return normalized;
    }
    if (isSingleSentinelObject(normalized)) {
      return { $smdb_json: normalized };
    }
  }
  return normalized;
}

function normalizeSqlParams(params: SqlParam[] = []): unknown[] {
  return params.map(normalizeSqlParam);
}

export class SimpleDbTransaction {
  readonly txId: string;
  readonly readLsn: number | bigint;
  readonly expiresInSecs: number;
  private readonly client: SimpleDbClient;
  private readonly durability?: Durability;
  private readonly database?: string;
  private finished = false;

  constructor(client: SimpleDbClient, txId: string, readLsn: number | bigint, expiresInSecs: number, durability?: Durability, database?: string) {
    this.client = client;
    this.txId = txId;
    this.readLsn = readLsn;
    this.expiresInSecs = expiresInSecs;
    this.durability = durability;
    this.database = database;
  }

  async query(sql: string, params: SqlParam[] = [], opts: QueryOptions = {}): Promise<QueryResult> {
    if (this.finished) throw new Error("Transaction is already finished");
    const dur = opts.durability ?? this.durability;
    const db = opts.database ?? this.database;
    return this.client._requestJson<QueryResult>(
      "POST",
      "/v1/query",
      {
        "x-tx-id": this.txId,
        "x-db-read-preference": "primary",
        ...(db ? { "x-db-database": db } : {}),
        ...(dur ? { "x-db-durability": dur.toLowerCase() } : {}),
      },
      { sql, params: normalizeSqlParams(params), tx_id: this.txId },
      false,
    );
  }

  async savepoint(name: string): Promise<void> {
    await this.query(`SAVEPOINT ${validateSavepointName(name)}`);
  }

  async releaseSavepoint(name: string): Promise<void> {
    await this.query(`RELEASE SAVEPOINT ${validateSavepointName(name)}`);
  }

  async rollbackToSavepoint(name: string): Promise<void> {
    await this.query(`ROLLBACK TO SAVEPOINT ${validateSavepointName(name)}`);
  }

  async commit(): Promise<number | bigint> {
    if (this.finished) throw new Error("Transaction is already finished");
    const idem = randomUuid();
    const headers: Record<string, string> = {
      "x-tx-id": this.txId,
      "x-db-read-preference": "primary",
      "idempotency-key": idem,
      ...(this.durability ? { "x-db-durability": this.durability.toLowerCase() } : {}),
    };
    const body = { tx_id: this.txId, ...(this.durability ? { durability: this.durability } : {}) };
    const maxAttempts = this.client._maxRetries + 1;
    let priorTransportErr: unknown = null;
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      try {
        if (attempt > 0) await this.client._verifyRetry(idem);
        const resp = await this.client._requestJson<{ commit_lsn: number | bigint }>("POST", "/v1/tx/commit", headers, body, false);
        this.finished = true;
        return resp.commit_lsn;
      } catch (err) {
        if (err instanceof GenerationMismatch) {
          this.finished = true;
          throw err;
        }
        if (err instanceof SimpleDbError) {
          if (err.httpStatus === 429 && attempt + 1 < maxAttempts) {
            await sleep(this.client._backoffDelayMs(attempt, null));
            continue;
          }
          if ((err.httpStatus === 502 || err.httpStatus === 503 || err.httpStatus === 504) && attempt + 1 < maxAttempts) {
            priorTransportErr = err;
            await sleep(this.client._backoffDelayMs(attempt, null));
            continue;
          }
          if (priorTransportErr !== null) {
            this.finished = true;
            if (priorTransportErr instanceof SimpleDbError) throw priorTransportErr;
            throw new SimpleDbError(503, 1205, "HY000", String(priorTransportErr), true);
          }
          if (err.httpStatus === 404 || err.httpStatus === 502 || err.httpStatus === 503 || err.httpStatus === 504) {
            this.finished = true;
          }
          throw err;
        }
        priorTransportErr = err;
        if (attempt + 1 < maxAttempts) {
          await sleep(this.client._backoffDelayMs(attempt, null));
          continue;
        }
        this.finished = true;
        throw err;
      }
    }
    throw priorTransportErr ?? new Error("Transaction commit retries exhausted");
  }

  async rollback(): Promise<void> {
    if (this.finished) return;
    this.finished = true;
    await this.client._requestJson<{ rolled_back: boolean }>(
      "POST",
      "/v1/tx/rollback",
      { "x-tx-id": this.txId, "x-db-read-preference": "primary" },
      { tx_id: this.txId },
      false,
    );
  }
}

export interface ClusterIdentity {
  readonly cluster_uuid: string;
  readonly generation: number;
}

export class GenerationMismatch extends SimpleDbError {
  readonly source?: ClusterIdentity;
  readonly idempotencyKey?: string;
  constructor(source?: ClusterIdentity, key?: string) {
    super(409, 1105, "HY000", "GENERATION_MISMATCH. Reconnect and verify pending writes.", false);
    this.name = "GenerationMismatch";
    this.source = source;
    this.idempotencyKey = key;
  }
}

class SessionBinding {
  readonly lifetime = new AbortController();
  readonly id?: ClusterIdentity;
  constructor(id?: ClusterIdentity) {
    if (id) this.id = Object.freeze({ ...id });
  }

  ensure(key?: string): void {
    if (this.lifetime.signal.aborted) throw new GenerationMismatch(this.id, key);
  }

  headers(): Record<string, string> {
    if (!this.id) return {};
    return { "x-db-cluster-uuid": this.id.cluster_uuid, "x-db-generation": String(this.id.generation) };
  }

  validate(headers: Headers, key?: string): void {
    const cluster = headers.get("x-db-cluster-uuid");
    const generation = headers.get("x-db-generation");
    if (cluster !== (this.id?.cluster_uuid ?? null) ||
        generation !== (this.id ? String(this.id.generation) : null)) this.lifetime.abort();
    this.ensure(key);
  }

  checkBody(status: number, raw: string, key?: string): void {
    if (status === 409) {
      try {
        if (JSON.parse(raw)?.error?.code === "GENERATION_MISMATCH") this.lifetime.abort();
      } catch { /* The server error decoder handles malformed bodies. */ }
    }
    this.ensure(key);
  }
}

export class SimpleDbClient {
  private binding = new SessionBinding();

  static async native(opts: SimpleDbClientOptions): Promise<SimpleDbClient> {
    const client = new SimpleDbClient(opts);
    client.binding = await client.discover();
    return client;
  }

  get clusterIdentity(): ClusterIdentity | undefined { return this.binding.id; }
  retire(): void { this.binding.lifetime.abort(); }

  private async discover(): Promise<SessionBinding> {
    const resp = await this.fetchImpl(this.baseUrl + "/v1/identity", {
      method: "GET", redirect: "error", cache: "no-store", signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (resp.status === 429 || (resp.status >= 502 && resp.status <= 504)) {
      throw parseServerError(resp.status, await resp.text());
    }
    if (resp.status !== 200) throw new GenerationMismatch();
    const raw = await resp.text();
    if (raw.length > 4096) throw new GenerationMismatch();
    let id: ClusterIdentity;
    try { id = JSON.parse(raw); } catch { throw new GenerationMismatch(); }
    if (!id || typeof id.cluster_uuid !== "string" ||
        !/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(id.cluster_uuid) ||
        id.cluster_uuid === "00000000-0000-0000-0000-000000000000" ||
        !Number.isSafeInteger(id.generation) || id.generation < 1) throw new GenerationMismatch();
    const binding = new SessionBinding({cluster_uuid: id.cluster_uuid, generation: id.generation});
    binding.validate(resp.headers);
    return binding;
  }

  /** @internal */
  async _verifyRetry(key?: string): Promise<void> {
    this.binding.ensure(key);
    const source = this.clusterIdentity;
    if (!source) return;
    try {
      const peer = (await this.discover()).id;
      if (peer?.cluster_uuid !== source.cluster_uuid || peer.generation !== source.generation) this.retire();
    } catch (err) {
      if (!(err instanceof GenerationMismatch)) throw err;
      this.retire();
    }
    this.binding.ensure(key);
  }

  async lookupReceipt(source: ClusterIdentity, scope: string, key: string, digest: string): Promise<{
    source: ClusterIdentity; state: "found" | "unknown"; source_lsn?: number | bigint; result?: unknown;
  }> {
    return this._requestJson("POST", "/v1/recovery/lookup", {}, {source, scope, key, digest}, false);
  }

  private observeHeaders(lsn: string | null, globalTs: string | null, catalog: string | null): void {
    this.binding.ensure();
    if (globalTs && /^\d+$/.test(globalTs)) {
      const ts = BigInt(globalTs);
      if (ts > this._lastGlobalTs) this._lastGlobalTs = ts;
    } else if (lsn && !catalog && /^\d+$/.test(lsn)) {
      this.observeLsn(BigInt(lsn));
    }
  }


  private readonly baseUrl: string;
  private readonly tenant: string;
  private readonly database: string;
  private readonly apiKey?: string;
  private readonly adminToken?: string;
  private readonly durability: Durability;
  private readonly readPreference: ReadPreference;
  private readonly maxRetries: number;
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly timeoutMs: number;
  private readonly fetchImpl: typeof globalThis.fetch;
  private _lastLsn: number | bigint = 0;
  private _lastGlobalTs = 0n;

  get lastGlobalTs(): bigint { return this._lastGlobalTs; }

  constructor(opts: SimpleDbClientOptions) {
    this.baseUrl = opts.url.replace(/\/+$/, "");
    this.tenant = opts.tenant ?? "default";
    this.database = opts.database ?? "default";
    this.apiKey = opts.apiKey;
    this.adminToken = opts.adminToken;
    this.durability = opts.durability ?? "sync";
    this.readPreference = opts.readPreference ?? "auto";
    this.maxRetries = opts.retry?.maxRetries ?? 3;
    this.baseBackoffMs = opts.retry?.baseBackoffMs ?? 25;
    this.maxBackoffMs = opts.retry?.maxBackoffMs ?? 1000;
    this.timeoutMs = opts.timeoutMs ?? 30_000;
    this.fetchImpl = opts.fetch ?? globalThis.fetch.bind(globalThis);
  }

  get lastLsn(): number | bigint {
    return this._lastLsn;
  }

  observeLsn(lsn: number | bigint): void {
    this.binding.ensure();
    if (typeof lsn === "number" && !Number.isSafeInteger(lsn)) return;
    if (lsn > this._lastLsn) this._lastLsn = lsn > Number.MAX_SAFE_INTEGER ? BigInt(lsn) : Number(lsn);
  }

  newSession(): SimpleDbClient {
    const child = new SimpleDbClient({
      url: this.baseUrl,
      tenant: this.tenant,
      database: this.database,
      apiKey: this.apiKey,
      adminToken: this.adminToken,
      durability: this.durability,
      readPreference: this.readPreference,
      retry: { maxRetries: this.maxRetries, baseBackoffMs: this.baseBackoffMs, maxBackoffMs: this.maxBackoffMs },
      timeoutMs: this.timeoutMs,
      fetch: this.fetchImpl,
    });
    child.binding = this.binding;
    return child;
  }

  forTenant(tenant: string, apiKey?: string): SimpleDbClient {
    const child = new SimpleDbClient({
      url: this.baseUrl,
      tenant,
      database: this.database,
      apiKey,
      adminToken: this.adminToken,
      durability: this.durability,
      readPreference: this.readPreference,
      retry: { maxRetries: this.maxRetries, baseBackoffMs: this.baseBackoffMs, maxBackoffMs: this.maxBackoffMs },
      timeoutMs: this.timeoutMs,
      fetch: this.fetchImpl,
    });
    child.binding = this.binding;
    return child;
  }

  private buildHeaders(extra: Record<string, string> = {}, isAdmin = false): Record<string, string> {
    this.binding.ensure(extra["idempotency-key"]);
    extra = { ...extra, ...this.binding.headers() };
    if (isAdmin) {
      return {
        "content-type": "application/json",
        ...(this.adminToken ? { authorization: `Bearer ${this.adminToken}` } : {}),
        ...extra,
      };
    }
    return {
      "content-type": "application/json",
      "x-db-tenant": this.tenant,
      "x-db-database": this.database,
      "x-db-durability": this.durability.toLowerCase(),
      "x-db-read-preference": this.readPreference,
      ...(this._lastGlobalTs && !extra["x-db-as-of-lsn"] ? { "x-db-min-global-ts": String(this._lastGlobalTs) } : {}),
      ...(this.apiKey ? { authorization: `Bearer ${this.apiKey}` } : {}),
      ...extra,
    };
  }

  /** @internal */
  get _maxRetries(): number {
    return this.maxRetries;
  }

  /** @internal */
  _backoffDelayMs(attempt: number, retryAfterHeader: string | null): number {
    return this.backoffDelayMs(attempt, retryAfterHeader);
  }

  private backoffDelayMs(attempt: number, retryAfterHeader: string | null): number {
    if (retryAfterHeader) {
      const secs = Number(retryAfterHeader);
      if (Number.isFinite(secs) && secs > 0) return Math.min(secs * 1000, this.maxBackoffMs);
    }
    return Math.min(this.baseBackoffMs * 2 ** Math.min(attempt, 10), this.maxBackoffMs);
  }

  /** @internal */
  async _requestJson<T>(
    method: string,
    path: string,
    extraHeaders: Record<string, string>,
    body: unknown,
    allowRetry: boolean,
    isAdmin = false,
  ): Promise<T> {
    const url = `${this.baseUrl}${path}`;
    const headers = this.buildHeaders(extraHeaders, isAdmin);
    const key = headers["idempotency-key"];
    const lookup = path === "/v1/recovery/lookup";
    if (lookup) delete headers["x-db-min-global-ts"];
    const payload = body === undefined ? undefined : JSON.stringify(body);
    const maxAttempts = allowRetry ? this.maxRetries + 1 : 1;

    let lastErr: unknown;
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), this.timeoutMs);
      try {
        if (attempt > 0) await this._verifyRetry(key);
        this.binding.ensure(key);
        const resp = await this.fetchImpl(url, {
          method,
          headers,
          body: payload,
          signal: AbortSignal.any([controller.signal, this.binding.lifetime.signal]),
          redirect: "error",
        });
        this.binding.validate(resp.headers, key);
        const lsnHdr = resp.headers.get("x-db-lsn");
        const globalTs = resp.headers.get("x-db-global-ts");
        const catalog = resp.headers.get("x-db-catalog-version");
        const text = await resp.text();
        this.binding.checkBody(resp.status, text, key);
        if (!lookup) this.observeHeaders(lsnHdr, globalTs, catalog);
        if (resp.ok) {
          try {
            const result = (text ? parseJsonPreservingBigInts<T>(text) : {}) as T;
            if (!isAdmin && !lookup && !lsnHdr && !globalTs && !catalog && result && typeof result === "object") {
              const obj = result as Record<string, unknown>;
              const value = obj.lsn ?? obj.commit_lsn ?? obj.read_lsn;
              if (typeof value === "number" || typeof value === "bigint") this.observeLsn(value);
            }
            return result;
          } catch (parseErr) {
            throw new SimpleDbError(resp.status, 1105, "HY000", `invalid JSON response: ${String(parseErr)}`, false);
          }
        }
        const err = parseServerError(resp.status, text);
        if (allowRetry && attempt + 1 < maxAttempts && err.retryable) {
          await sleep(this.backoffDelayMs(attempt, resp.headers.get("retry-after")));
          lastErr = err;
          continue;
        }
        throw err;
      } catch (err) {
        this.binding.ensure(key);
        if (err instanceof SimpleDbError) throw err;
        if (allowRetry && attempt + 1 < maxAttempts) {
          await sleep(this.backoffDelayMs(attempt, null));
          lastErr = err;
          continue;
        }
        throw err;
      } finally {
        clearTimeout(timer);
      }
    }
    throw lastErr;
  }

  async query(sql: string, params: SqlParam[] = [], opts: QueryOptions = {}): Promise<QueryResult> {
    const extra: Record<string, string> = {};
    if (opts.database) extra["x-db-database"] = opts.database;
    if (opts.durability) extra["x-db-durability"] = opts.durability.toLowerCase();
    if (opts.readPreference) extra["x-db-read-preference"] = opts.readPreference;
    const minLsn = opts.minLsn ?? (opts.asOfLsn === undefined && this._lastLsn > 0 ? this._lastLsn : undefined);
    if (minLsn !== undefined) extra["x-db-min-lsn"] = String(minLsn);
    if (opts.asOfLsn !== undefined) extra["x-db-as-of-lsn"] = String(opts.asOfLsn);
    const idem = opts.idempotencyKey ?? (sql.includes(";") || looksLikeWrite(sql) ? randomUuid() : undefined);
    if (idem) extra["idempotency-key"] = idem;

    const res = await this._requestJson<QueryResult>("POST", "/v1/query", extra, { sql, params: normalizeSqlParams(params) }, true);
    return res;
  }

  async queryBatch(queries: Statement[], opts: QueryOptions = {}): Promise<QueryBatchResult> {
    const extra: Record<string, string> = {};
    if (opts.database) extra["x-db-database"] = opts.database;
    if (opts.durability) extra["x-db-durability"] = opts.durability.toLowerCase();
    if (opts.readPreference) extra["x-db-read-preference"] = opts.readPreference;
    const minLsn = opts.minLsn ?? (opts.asOfLsn === undefined && this._lastLsn > 0 ? this._lastLsn : undefined);
    if (minLsn !== undefined) extra["x-db-min-lsn"] = String(minLsn);
    if (opts.asOfLsn !== undefined) extra["x-db-as-of-lsn"] = String(opts.asOfLsn);
    const hasWrite = queries.some((q) => looksLikeWrite(q.sql));
    const res = await this._requestJson<QueryBatchResult>(
      "POST",
      "/v1/query/batch",
      extra,
      { queries: queries.map((q) => ({ sql: q.sql, params: normalizeSqlParams(q.params ?? []) })) },
      !hasWrite,
    );
    return res;
  }

  async txBatch(statements: Statement[], opts: TxOptions = {}): Promise<BatchTxResult> {
    const extra: Record<string, string> = {
      "x-db-read-preference": "primary",
      "idempotency-key": randomUuid(),
    };
    if (this._lastLsn > 0) extra["x-db-min-lsn"] = String(this._lastLsn);
    if (opts.database) extra["x-db-database"] = opts.database;
    if (opts.durability) extra["x-db-durability"] = opts.durability.toLowerCase();
    const res = await this._requestJson<BatchTxResult>(
      "POST",
      "/v1/tx/batch",
      extra,
      {
        ...(opts.isolation ? { isolation: opts.isolation } : {}),
        ...(opts.durability ? { durability: opts.durability } : {}),
        statements: statements.map((s) => ({ sql: s.sql, params: normalizeSqlParams(s.params ?? []) })),
      },
      true,
    );
    return res;
  }

  async queryStream(
    sql: string,
    params: SqlParam[] = [],
    opts: QueryOptions = {},
  ): Promise<{ header: StreamHeader; rows: AsyncGenerator<unknown[], void, unknown> }> {
    const extra: Record<string, string> = {};
    if (opts.database) extra["x-db-database"] = opts.database;
    if (opts.readPreference) extra["x-db-read-preference"] = opts.readPreference;
    const minLsn = opts.minLsn ?? (opts.asOfLsn === undefined && this._lastLsn > 0 ? this._lastLsn : undefined);
    if (minLsn !== undefined) extra["x-db-min-lsn"] = String(minLsn);
    if (opts.asOfLsn !== undefined) extra["x-db-as-of-lsn"] = String(opts.asOfLsn);

    const binding = this.binding;
    binding.ensure();
    const timeoutMs = this.timeoutMs;
    const makeTimeoutError = () => new Error(`SimpleDB queryStream timed out after ${timeoutMs}ms`);
    const controller = new AbortController();
    let headerTimer: ReturnType<typeof setTimeout> | undefined = setTimeout(
      () => controller.abort(makeTimeoutError()),
      timeoutMs,
    );
    const clearHeaderTimer = () => {
      if (headerTimer !== undefined) {
        clearTimeout(headerTimer);
        headerTimer = undefined;
      }
    };
    const raceWithAbort = <T>(p: Promise<T>): Promise<T> => {
      if (controller.signal.aborted) {
        p.catch(() => {});
        return Promise.reject(controller.signal.reason ?? makeTimeoutError());
      }
      p.catch(() => {});
      return new Promise<T>((resolve, reject) => {
        const onAbort = () => reject(controller.signal.reason ?? makeTimeoutError());
        controller.signal.addEventListener("abort", onAbort, { once: true });
        p.then(
          (v) => {
            controller.signal.removeEventListener("abort", onAbort);
            resolve(v);
          },
          (e) => {
            controller.signal.removeEventListener("abort", onAbort);
            reject(e);
          },
        );
      });
    };

    let resp: Response;
    try {
      resp = await raceWithAbort(
        this.fetchImpl(`${this.baseUrl}/v1/query/stream`, {
          method: "POST",
          headers: this.buildHeaders(extra),
          body: JSON.stringify({ sql, params: normalizeSqlParams(params) }),
          signal: AbortSignal.any([controller.signal, this.binding.lifetime.signal]),
          redirect: "error",
        }),
      );
      binding.validate(resp.headers);
      if (!resp.ok) {
        const errText = await raceWithAbort(resp.text());
        binding.checkBody(resp.status, errText);
        throw parseServerError(resp.status, errText);
      }
    } catch (err) {
      clearHeaderTimer();
      binding.ensure();
      throw err;
    }

    const lsnHdr = resp.headers.get("x-db-lsn");
    const globalTs = resp.headers.get("x-db-global-ts");
    const catalog = resp.headers.get("x-db-catalog-version");

    if (resp.body && typeof resp.body.getReader === "function") {
      // Headers arrived on 200 OK; clear initial header timer and enforce per-read idle timeout.
      clearHeaderTimer();
      const reader = resp.body.getReader();
      const decoder = new TextDecoder();
      let buf = "";
      let headerLine: string | null = null;
      let done = false;

      const readWithTimeout = async () => {
        binding.ensure();
        let readTimer: ReturnType<typeof setTimeout> | undefined;
        const timeoutErr = makeTimeoutError();
        const readPromise = reader.read();
        readPromise.catch(() => {});
        try {
          return await Promise.race([
            readPromise,
            new Promise<never>((_, reject) => {
              readTimer = setTimeout(() => {
                controller.abort(timeoutErr);
                reader.cancel(timeoutErr).catch(() => {});
                reject(timeoutErr);
              }, timeoutMs);
            }),
          ]);
        } finally {
          if (readTimer !== undefined) {
            clearTimeout(readTimer);
            readTimer = undefined;
          }
        }
      };

      let header: StreamHeader;
      try {
        while (headerLine === null) {
          const nl = buf.indexOf("\n");
          if (nl >= 0) {
            const line = buf.slice(0, nl).trim();
            buf = buf.slice(nl + 1);
            if (line.length > 0) headerLine = line;
            continue;
          }
          const chunk = await readWithTimeout();
          if (chunk.done) {
            done = true;
            buf += decoder.decode();
            const trimmed = buf.trim();
            buf = "";
            if (trimmed.length > 0) headerLine = trimmed;
            break;
          }
          buf += decoder.decode(chunk.value, { stream: true });
        }
        if (!headerLine) {
          throw new Error("Empty NDJSON stream response");
        }
        header = parseJsonPreservingBigInts<StreamHeader>(headerLine);
      } catch (err) {
        if (!done && !controller.signal.aborted) controller.abort();
        reader.cancel().catch(() => {});
        throw err;
      }
      this.observeHeaders(lsnHdr, globalTs, catalog);
      if (!lsnHdr && !globalTs && !catalog && (typeof header.lsn === "number" || typeof header.lsn === "bigint")) {
        this.observeLsn(header.lsn);
      }

      async function* streamGen(): AsyncGenerator<unknown[], void, unknown> {
        let isDone = done;
        try {
          while (true) {
            binding.ensure();
            let nl = buf.indexOf("\n");
            while (nl >= 0) {
              const line = buf.slice(0, nl).trim();
              buf = buf.slice(nl + 1);
              binding.ensure();
              if (line.length > 0) yield parseJsonPreservingBigInts<unknown[]>(line);
              nl = buf.indexOf("\n");
            }
            if (isDone) break;
            const chunk = await readWithTimeout();
            binding.ensure();
            if (chunk.done) {
              isDone = true;
              buf += decoder.decode();
              const rest = buf.trim();
              buf = "";
              if (rest.length > 0) yield parseJsonPreservingBigInts<unknown[]>(rest);
              break;
            }
            buf += decoder.decode(chunk.value, { stream: true });
          }
        } catch (err) {
          binding.ensure();
          throw err;
        } finally {
          if (!isDone && !controller.signal.aborted) controller.abort();
          reader.cancel().catch(() => {});
        }
      }
      return { header, rows: streamGen() };
    }

    let text: string;
    try {
      text = await raceWithAbort(resp.text());
    } finally {
      clearHeaderTimer();
    }
    const lines = text.split("\n").filter((l) => l.trim().length > 0);
    if (lines.length === 0) throw new Error("Empty NDJSON stream response");
    const header = parseJsonPreservingBigInts<StreamHeader>(lines[0]);
    this.observeHeaders(lsnHdr, globalTs, catalog);
      if (!lsnHdr && !globalTs && !catalog && (typeof header.lsn === "number" || typeof header.lsn === "bigint")) {
      this.observeLsn(header.lsn);
    }

    async function* rowGen(): AsyncGenerator<unknown[], void, unknown> {
      for (let i = 1; i < lines.length; i++) {
        binding.ensure();
        yield parseJsonPreservingBigInts<unknown[]>(lines[i]);
      }
    }
    return { header, rows: rowGen() };
  }

  async beginTx(opts: TxOptions = {}): Promise<SimpleDbTransaction> {
    const extra: Record<string, string> = { "x-db-read-preference": "primary" };
    if (this._lastLsn > 0) extra["x-db-min-lsn"] = String(this._lastLsn);
    if (opts.durability) extra["x-db-durability"] = opts.durability.toLowerCase();
    const resp = await this._requestJson<{ tx_id: string; read_lsn: number | bigint; expires_in_secs: number }>(
      "POST",
      "/v1/tx/begin",
      extra,
      {
        ...(opts.isolation ? { isolation: opts.isolation } : {}),
        read_only: opts.readOnly ?? false,
      },
      true,
    );
    return new SimpleDbTransaction(this, resp.tx_id, resp.read_lsn, resp.expires_in_secs, opts.durability, opts.database);
  }

  async withTransaction<T>(fn: (tx: SimpleDbTransaction) => Promise<T>, opts: TxOptions = {}): Promise<T> {
    const maxAttempts = this.maxRetries + 1;
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      const tx = await this.beginTx(opts);
      let result: T;
      try {
        result = await fn(tx);
      } catch (err) {
        await tx.rollback().catch(() => {});
        if (err instanceof SimpleDbError && err.retryable && attempt + 1 < maxAttempts) {
          await sleep(this.backoffDelayMs(attempt, null));
          continue;
        }
        throw err;
      }
      try {
        await tx.commit();
        return result;
      } catch (err) {
        await tx.rollback().catch(() => {});
        // Never re-run fn(tx) after an ambiguous commit error (502/503/504/network)
        if (
          err instanceof SimpleDbError &&
          err.retryable &&
          err.httpStatus !== 0 &&
          err.httpStatus !== 502 &&
          err.httpStatus !== 503 &&
          err.httpStatus !== 504 &&
          attempt + 1 < maxAttempts
        ) {
          await sleep(this.backoffDelayMs(attempt, null));
          continue;
        }
        throw err;
      }
    }
    throw new Error("Transaction retries exhausted");
  }

  // --- Health & Admin Helpers ---

  async health(): Promise<Record<string, unknown>> {
    return this._requestJson("GET", "/v1/health", {}, undefined, true, true);
  }

  async adminCreateTenant(slug: string, quota?: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this._requestJson("POST", "/v1/admin/tenants", {}, { slug, ...(quota ? { quota } : {}) }, false, true);
  }

  async adminDiagnostics(kind: "slow-queries" | "locks" | "deadlocks" | "txns" | "audit"): Promise<Record<string, unknown>> {
    return this._requestJson("GET", `/v1/admin/diagnostics/${kind}`, {}, undefined, true, true);
  }

  async adminKillTxn(txId: string): Promise<Record<string, unknown>> {
    return this._requestJson("POST", `/v1/admin/diagnostics/txns/${encodeURIComponent(txId)}/kill`, {}, {}, false, true);
  }
}

function parseServerError(status: number, raw: string): SimpleDbError {
  try {
    const parsed = JSON.parse(raw) as ErrorEnvelope;
    if (parsed.error) {
      return new SimpleDbError(
        status,
        parsed.error.code ?? 1105,
        parsed.error.sql_state ?? "HY000",
        parsed.error.message ?? raw,
        Boolean(parsed.error.retryable),
        parsed.error.statement_index,
      );
    }
  } catch {
    // non-JSON fallback
  }
  return new SimpleDbError(status, 1105, "HY000", raw || `HTTP ${status}`, status === 429 || status === 502 || status === 503 || status === 504);
}

export { createDrizzleProxy } from "./adapters/drizzle.ts";
export type {
  DrizzleBatchCallback,
  DrizzleMethod,
  DrizzleProxyResult,
  DrizzleRemoteCallback,
  DrizzleSimpleDbProxy,
} from "./adapters/drizzle.ts";

export { createPrismaAdapter, PrismaColumnType } from "./adapters/prisma.ts";
export type {
  PrismaColumnTypeValue,
  PrismaDriverAdapter,
  PrismaQuery,
  PrismaResult,
  PrismaResultSet,
  PrismaTransaction,
} from "./adapters/prisma.ts";
