import { isWriteOrDdl } from '../utils/sqlParser';
import { boundFetch, checkResponse, parseLsn, parsePayload, readPayload } from './session';
import type {
  Lsn,
  ApiErrorBody,
  AuthMeResponse,
  BatchTxRequest,
  BatchTxResponse,
  BeginTxRequest,
  BeginTxResponse,
  ColumnMeta,
  CommitTxResponse,
  ConnectionProfile,
  Durability,
  HealthInfo,
  NodeRole,
  OidcPublicConfig,
  QueryBatchRequest,
  QueryBatchResponse,
  QueryRequest,
  QueryResponse,
  RollbackTxResponse,
  SchemaResponse,
} from './types';

export class SimpleDbApiError extends Error {
  status: number;
  code?: number;
  sqlState?: string;
  retryable?: boolean;
  traceId?: string;

  constructor(
    message: string,
    opts: { status: number; code?: number; sqlState?: string; retryable?: boolean; traceId?: string },
  ) {
    super(message);
    this.name = 'SimpleDbApiError';
    this.status = opts.status;
    this.code = opts.code;
    this.sqlState = opts.sqlState;
    this.retryable = opts.retryable;
    this.traceId = opts.traceId;
  }
}

export interface RequestOverrides {
  database?: string;
  txId?: string;
  minLsn?: Lsn;
  asOfLsn?: Lsn;
  durability?: Durability;
  timeoutMs?: number;
  signal?: AbortSignal;
}

export interface ResponseMeta {
  clientMs: number;
  traceId?: string;
  routedVia?: string;
  lsn?: Lsn;
  nodeRole?: NodeRole;
}

function resolveUrl(baseUrl: string, path: string): string {
  const clean = baseUrl.trim().replace(/\/+$/, '');
  return clean ? `${clean}${path}` : path;
}

function buildHeaders(
  profile: ConnectionProfile,
  opts: RequestOverrides = {},
  includeJsonContentType = true,
): Record<string, string> {
  const headers: Record<string, string> = {};
  if (includeJsonContentType) {
    headers['Content-Type'] = 'application/json';
  }
  if (profile.tenant.trim()) {
    headers['X-DB-Tenant'] = profile.tenant.trim();
  }
  const db = opts.database ?? profile.database;
  if (db && db.trim()) {
    headers['X-DB-Database'] = db.trim();
  }
  if (profile.apiKey.trim()) {
    headers['Authorization'] = `Bearer ${profile.apiKey.trim()}`;
  }
  if (profile.readPreference && profile.readPreference !== 'auto') {
    headers['X-DB-Read-Preference'] = profile.readPreference;
  }
  const durability = opts.durability ?? profile.durability;
  if (durability === 'async') {
    headers['X-DB-Durability'] = 'async';
  }
  if (opts.txId) {
    headers['X-TX-ID'] = opts.txId;
  }
  if (opts.asOfLsn !== undefined) {
    headers['X-DB-As-Of-LSN'] = String(opts.asOfLsn);
  } else if (opts.minLsn !== undefined && BigInt(opts.minLsn) > 0n) {
    headers['X-DB-Min-LSN'] = String(opts.minLsn);
  }
  const timeoutMs = opts.timeoutMs ?? profile.timeoutMs;
  if (timeoutMs !== undefined && timeoutMs > 0) {
    headers['X-DB-Timeout-Ms'] = String(Math.floor(timeoutMs));
  }
  return headers;
}

function parseMeta(resp: Response, startMs: number): ResponseMeta {
  const lsnHeader = resp.headers.get('x-db-lsn');
  const roleHeader = resp.headers.get('x-db-node-role') as NodeRole | null;
  return {
    clientMs: performance.now() - startMs,
    traceId: resp.headers.get('x-db-trace-id') ?? undefined,
    routedVia: resp.headers.get('x-db-routed-via') ?? undefined,
    lsn: lsnHeader ? parseLsn(lsnHeader) : undefined,
    nodeRole: roleHeader ?? undefined,
  };
}

async function throwIfNotOk(resp: Response): Promise<void> {
  checkResponse(resp);
  if (resp.ok) return;
  const traceId = resp.headers.get('x-db-trace-id') ?? undefined;
  const text = await resp.text().catch(() => '');
  try {
    const parsed = JSON.parse(text) as { error?: ApiErrorBody };
    if (parsed && parsed.error) {
      checkResponse(resp, parsed.error.code);
      throw new SimpleDbApiError(parsed.error.message, {
        status: resp.status,
        code: parsed.error.code,
        sqlState: parsed.error.sql_state,
        retryable: parsed.error.retryable,
        traceId,
      });
    }
  } catch (err) {
    checkResponse(resp);
    if (err instanceof SimpleDbApiError) throw err;
  }
  throw new SimpleDbApiError(text || `HTTP ${resp.status} ${resp.statusText}`, {
    status: resp.status,
    traceId,
  });
}

export async function fetchHealth(
  profile: ConnectionProfile,
  signal?: AbortSignal,
): Promise<HealthInfo> {
  const resp = await boundFetch(profile, resolveUrl(profile.baseUrl, '/v1/health'), {
    method: 'GET',
    signal,
  });
  await throwIfNotOk(resp);
  const raw = (await readPayload(resp)) as Record<string, unknown>;
  const role = (raw.role as NodeRole) || 'primary';
  const visible = raw.visible_lsn ?? raw.primary_lsn ?? 0;
  const visible_lsn = parseLsn(String(visible));
  return {
    status: String(raw.status ?? 'ok'),
    role,
    cell_id: typeof raw.cell_id === 'string' ? raw.cell_id : undefined,
    visible_lsn,
    writer_epoch: typeof raw.writer_epoch === 'number' ? raw.writer_epoch : undefined,
    active_txns: typeof raw.active_txns === 'number' ? raw.active_txns : undefined,
    primary_url: typeof raw.primary_url === 'string' ? raw.primary_url : undefined,
    primary_healthy: typeof raw.primary_healthy === 'boolean' ? raw.primary_healthy : undefined,
    healthy_replicas: typeof raw.healthy_replicas === 'number' ? raw.healthy_replicas : undefined,
    total_replicas: typeof raw.total_replicas === 'number' ? raw.total_replicas : undefined,
  };
}

export async function fetchOidcConfig(
  profile: ConnectionProfile,
  signal?: AbortSignal,
): Promise<OidcPublicConfig> {
  const resp = await boundFetch(profile, resolveUrl(profile.baseUrl, '/v1/auth/oidc/config'), {
    method: 'GET',
    signal,
  });
  await throwIfNotOk(resp);
  return (await readPayload(resp)) as OidcPublicConfig;
}

export async function fetchAuthMe(
  profile: ConnectionProfile,
  signal?: AbortSignal,
): Promise<AuthMeResponse> {
  const resp = await boundFetch(profile, resolveUrl(profile.baseUrl, '/v1/auth/me'), {
    method: 'GET',
    headers: buildHeaders(profile, {}, false),
    signal,
  });
  await throwIfNotOk(resp);
  return (await readPayload(resp)) as AuthMeResponse;
}

export async function fetchSchema(
  profile: ConnectionProfile,
  opts: RequestOverrides = {},
): Promise<{ data: SchemaResponse; meta: ResponseMeta }> {
  const start = performance.now();
  const qs = new URLSearchParams();
  const db = opts.database ?? profile.database;
  if (db) qs.set('database', db);
  if (opts.asOfLsn !== undefined) qs.set('as_of_lsn', String(opts.asOfLsn));
  if (opts.minLsn !== undefined && BigInt(opts.minLsn) > 0n && opts.asOfLsn === undefined) {
    qs.set('min_lsn', String(opts.minLsn));
  }
  if (opts.txId && opts.asOfLsn === undefined) qs.set('tx_id', opts.txId);

  const query = qs.toString();
  const url = resolveUrl(profile.baseUrl, `/v1/schema${query ? `?${query}` : ''}`);
  const resp = await boundFetch(profile, url, {
    method: 'GET',
    headers: buildHeaders(profile, opts, false),
    signal: opts.signal,
  });
  await throwIfNotOk(resp);
  const data = (await readPayload(resp)) as SchemaResponse;
  return { data, meta: parseMeta(resp, start) };
}

export async function executeQuery(
  profile: ConnectionProfile,
  req: QueryRequest,
  opts: RequestOverrides = {},
): Promise<{ data: QueryResponse; meta: ResponseMeta }> {
  const start = performance.now();
  const payload: QueryRequest = {
    sql: req.sql,
    params: req.params && req.params.length > 0 ? req.params : undefined,
    database: req.database ?? opts.database ?? profile.database,
    tx_id: req.tx_id ?? opts.txId,
    as_of_lsn: req.as_of_lsn ?? opts.asOfLsn,
    min_lsn: opts.asOfLsn !== undefined ? undefined : (req.min_lsn ?? opts.minLsn),
    durability: req.durability ?? opts.durability ?? profile.durability,
    timeout_ms: req.timeout_ms ?? opts.timeoutMs ?? profile.timeoutMs,
  };
  const { min_lsn, as_of_lsn, ...query } = payload;
  const resp = await boundFetch(profile, resolveUrl(profile.baseUrl, '/v1/query'), {
    method: 'POST',
    headers: buildHeaders(profile, { ...opts, minLsn: min_lsn, asOfLsn: as_of_lsn }),
    body: JSON.stringify(query),
    signal: opts.signal,
  }, !query.tx_id && isWriteOrDdl(query.sql));
  await throwIfNotOk(resp);
  const data = (await readPayload(resp)) as QueryResponse;
  return { data, meta: parseMeta(resp, start) };
}

export async function executeQueryBatch(
  profile: ConnectionProfile,
  req: QueryBatchRequest,
  opts: RequestOverrides = {},
): Promise<{ data: QueryBatchResponse; meta: ResponseMeta }> {
  const start = performance.now();
  const payload: QueryBatchRequest = {
    database: req.database ?? opts.database ?? profile.database,
    durability: req.durability ?? opts.durability ?? profile.durability,
    as_of_lsn: req.as_of_lsn ?? opts.asOfLsn,
    min_lsn: opts.asOfLsn !== undefined ? undefined : (req.min_lsn ?? opts.minLsn),
    queries: req.queries,
  };
  const { min_lsn, as_of_lsn, ...query } = payload;
  const resp = await boundFetch(profile, resolveUrl(profile.baseUrl, '/v1/query/batch'), {
    method: 'POST',
    headers: buildHeaders(profile, { ...opts, minLsn: min_lsn, asOfLsn: as_of_lsn }),
    body: JSON.stringify(query),
    signal: opts.signal,
  });
  await throwIfNotOk(resp);
  const data = (await readPayload(resp)) as QueryBatchResponse;
  return { data, meta: parseMeta(resp, start) };
}

export async function executeTxBatch(
  profile: ConnectionProfile,
  req: BatchTxRequest,
  opts: RequestOverrides = {},
): Promise<{ data: BatchTxResponse; meta: ResponseMeta }> {
  const start = performance.now();
  const payload: BatchTxRequest = {
    database: req.database ?? opts.database ?? profile.database,
    isolation: req.isolation,
    durability: req.durability ?? opts.durability ?? profile.durability,
    statements: req.statements,
  };
  const resp = await boundFetch(profile, resolveUrl(profile.baseUrl, '/v1/tx/batch'), {
    method: 'POST',
    headers: buildHeaders(profile, opts, true),
    body: JSON.stringify(payload),
    signal: opts.signal,
  });
  await throwIfNotOk(resp);
  const data = (await readPayload(resp)) as BatchTxResponse;
  return { data, meta: parseMeta(resp, start) };
}

export interface StreamHeaderPayload {
  columns: ColumnMeta[];
  lsn: Lsn;
  node_role: NodeRole;
  rows_affected: number;
}

export async function streamQuery(
  profile: ConnectionProfile,
  req: QueryRequest,
  opts: RequestOverrides,
  callbacks: {
    onHeader: (hdr: StreamHeaderPayload, meta: ResponseMeta) => void;
    onRows: (chunk: unknown[][]) => void;
    onDone: (meta: ResponseMeta) => void;
  },
): Promise<void> {
  const start = performance.now();
  const payload: QueryRequest = {
    sql: req.sql,
    params: req.params && req.params.length > 0 ? req.params : undefined,
    database: req.database ?? opts.database ?? profile.database,
    tx_id: req.tx_id ?? opts.txId,
    as_of_lsn: req.as_of_lsn ?? opts.asOfLsn,
    min_lsn: opts.asOfLsn !== undefined ? undefined : (req.min_lsn ?? opts.minLsn),
    durability: req.durability ?? opts.durability ?? profile.durability,
    timeout_ms: req.timeout_ms ?? opts.timeoutMs ?? profile.timeoutMs,
  };
  const { min_lsn, as_of_lsn, ...query } = payload;
  const resp = await boundFetch(profile, resolveUrl(profile.baseUrl, '/v1/query/stream'), {
    method: 'POST',
    headers: buildHeaders(profile, { ...opts, minLsn: min_lsn, asOfLsn: as_of_lsn }),
    body: JSON.stringify(query),
    signal: opts.signal,
  });
  await throwIfNotOk(resp);
  const initialMeta = parseMeta(resp, start);
  const reader = resp.body?.getReader();
  if (!reader) {
    throw new SimpleDbApiError('Streaming body is unavailable', { status: 500 });
  }
  const decoder = new TextDecoder();
  let buffer = '';
  let gotHeader = false;
  let pendingRows: unknown[][] = [];
  let lastFlush = performance.now();

  const flushRows = () => {
    if (pendingRows.length > 0) {
      checkResponse(resp);
      callbacks.onRows(pendingRows);
      pendingRows = [];
      lastFlush = performance.now();
    }
  };

  try {
    while (true) {
      const { done, value } = await reader.read();
      checkResponse(resp);
      if (value) {
        buffer += decoder.decode(value, { stream: !done });
      } else if (done) {
        buffer += decoder.decode();
      }
      if (value || done) {
        let nl = buffer.indexOf('\n');
        while (nl !== -1) {
          const line = buffer.slice(0, nl).trim();
          buffer = buffer.slice(nl + 1);
          if (line.length > 0) {
            if (!gotHeader) {
              gotHeader = true;
              const hdr = parsePayload(line) as StreamHeaderPayload;
              callbacks.onHeader(hdr, initialMeta);
            } else {
              pendingRows.push(JSON.parse(line) as unknown[]);
              if (pendingRows.length >= 256 || performance.now() - lastFlush > 60) {
                flushRows();
              }
            }
          }
          nl = buffer.indexOf('\n');
        }
      }
      if (done) {
        const tail = buffer.trim();
        if (tail.length > 0) {
          if (!gotHeader) {
            gotHeader = true;
            callbacks.onHeader(parsePayload(tail) as StreamHeaderPayload, initialMeta);
          } else {
            pendingRows.push(JSON.parse(tail) as unknown[]);
          }
        }
        flushRows();
        checkResponse(resp);
        callbacks.onDone({ ...initialMeta, clientMs: performance.now() - start });
        break;
      }
    }
  } finally {
    reader.cancel().catch(() => {});
  }
}

export async function beginTx(
  profile: ConnectionProfile,
  req: BeginTxRequest = {},
): Promise<{ data: BeginTxResponse; meta: ResponseMeta }> {
  const start = performance.now();
  const resp = await boundFetch(profile, resolveUrl(profile.baseUrl, '/v1/tx/begin'), {
    method: 'POST',
    headers: buildHeaders(profile, {}, true),
    body: JSON.stringify(req),
  });
  await throwIfNotOk(resp);
  const data = (await readPayload(resp)) as BeginTxResponse;
  return { data, meta: parseMeta(resp, start) };
}

export async function commitTx(
  profile: ConnectionProfile,
  txId: string,
  durability?: Durability,
): Promise<{ data: CommitTxResponse; meta: ResponseMeta }> {
  const start = performance.now();
  const resp = await boundFetch(profile, resolveUrl(profile.baseUrl, '/v1/tx/commit'), {
    method: 'POST',
    headers: buildHeaders(profile, { txId, durability }, true),
    body: JSON.stringify({ tx_id: txId, durability: durability ?? profile.durability }),
  });
  await throwIfNotOk(resp);
  const data = (await readPayload(resp)) as CommitTxResponse;
  return { data, meta: parseMeta(resp, start) };
}

export async function rollbackTx(
  profile: ConnectionProfile,
  txId: string,
): Promise<{ data: RollbackTxResponse; meta: ResponseMeta }> {
  const start = performance.now();
  const resp = await boundFetch(profile, resolveUrl(profile.baseUrl, '/v1/tx/rollback'), {
    method: 'POST',
    headers: buildHeaders(profile, { txId }, true),
    body: JSON.stringify({ tx_id: txId }),
  });
  await throwIfNotOk(resp);
  const data = (await readPayload(resp)) as RollbackTxResponse;
  return { data, meta: parseMeta(resp, start) };
}
