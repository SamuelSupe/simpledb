import type { ConnectionProfile, Lsn } from './types';

const UUID_HEADER = 'x-db-cluster-uuid';
const GENERATION_HEADER = 'x-db-generation';
const sessions = new WeakMap<ConnectionProfile, StudioSession>();
const owners = new WeakMap<Response, { session: StudioSession; requestKey?: string }>();
type Identity = Readonly<{ cluster_uuid: string; generation: number }>;

function matches(h: Headers, id: Identity | null): boolean {
  return h.get(UUID_HEADER) === (id?.cluster_uuid ?? null)
    && h.get(GENERATION_HEADER) === (id ? String(id.generation) : null);
}

export class GenerationMismatch extends Error {
  constructor(readonly source: Identity | null, readonly keys: string[]) {
    super('GENERATION_MISMATCH');
  }
}

function nonce(): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), n => n.toString(16).padStart(2,'0')).join('');
}

export class StudioSession {
  readonly id = nonce();
  readonly lifetime = new AbortController();
  private identity?: Identity | null;
  private discovery?: Promise<void>;
  private readonly pending = new Set<string>();
  private mismatch: GenerationMismatch | null = null;
  private listeners = new Set<() => void>();

  subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  };
  failure = () => this.mismatch;

  attach(profile: ConnectionProfile): ConnectionProfile {
    const bound = { ...profile };
    sessions.set(bound, this);
    return bound;
  }

  check() {
    if (this.mismatch) throw this.mismatch;
    this.lifetime.signal.throwIfAborted();
  }

  retire(): never {
    this.check();
    this.mismatch = new GenerationMismatch(this.identity ?? null, [...this.pending]);
    this.lifetime.abort(this.mismatch);
    this.listeners.forEach(fn => fn());
    throw this.mismatch;
  }

  private async discover(profile: ConnectionProfile) {
    const base = profile.baseUrl.trim().replace(/\/+$/, '');
    const response = await fetch(base + '/v1/identity', {
      method: 'GET', redirect: 'error', cache: 'no-store',
      signal: AbortSignal.any([this.lifetime.signal, AbortSignal.timeout(10000)]),
    });
    if ([404, 405].includes(response.status) && matches(response.headers, null)) {
      this.identity = null;
      return;
    }
    if (response.status !== 200) throw new Error('HTTP ' + response.status);
    const id = await response.json() as Identity;
    if (typeof id?.cluster_uuid !== 'string' || !/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(id.cluster_uuid)
      || id.cluster_uuid === '00000000-0000-0000-0000-000000000000'
      || !Number.isSafeInteger(id.generation) || id.generation < 1 || !matches(response.headers, id)) {
      this.retire();
    }
    this.identity = id;
  }

  async send(profile: ConnectionProfile, url: string, init: RequestInit, write: boolean) {
    this.check();
    if (this.identity === undefined) {
      this.discovery ??= this.discover(profile).finally(() => { this.discovery = undefined; });
      await this.discovery;
    }
    this.check();
    const headers = new Headers(init.headers);
    let requestKey;
    if (this.identity) {
      headers.set(UUID_HEADER, this.identity.cluster_uuid);
      headers.set(GENERATION_HEADER, String(this.identity.generation));
      if (init.method === 'POST' &&
          (/\/v1\/tx\/(commit|batch)$/.test(url) ||
           (write && url.endsWith('/v1/query') && !headers.has('x-tx-id') && !headers.has('x-db-as-of-lsn')))) {
        requestKey = nonce();
        headers.set('idempotency-key', requestKey);
        this.pending.add(requestKey);
      }
    }
    const signal = init.signal ? AbortSignal.any([this.lifetime.signal, init.signal]) : this.lifetime.signal;
    const response = await fetch(url, { ...init, headers, signal, redirect: 'error', cache: 'no-store' });
    this.check();
    if (!matches(response.headers, this.identity ?? null)) this.retire();
    owners.set(response, {session: this, requestKey});
    return response;
  }

  finish(key?: string) {
    this.check();
    if (key) this.pending.delete(key);
  }
}

export function boundFetch(profile: ConnectionProfile, url: string, init: RequestInit, write = false) {
  const session = sessions.get(profile) ?? new StudioSession();
  sessions.set(profile, session);
  return session.send(profile, url, init, write);
}

export function checkResponse(r: Response, code?: unknown) {
  const owner = owners.get(r);
  if (code === 'GENERATION_MISMATCH') owner?.session.retire();
  owner?.session.check();
  if (code !== undefined && r.status >= 400 && r.status < 500) owner?.session.finish(owner.requestKey);
}

export function parseLsn(text: string): Lsn {
  if (!/^\d{1,20}$/.test(text) || BigInt(text) > 18446744073709551615n) throw new Error('Invalid LSN');
  return BigInt(text) <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(text) : String(BigInt(text));
}
export function maxLsn(a: Lsn, b: Lsn): Lsn {
  return BigInt(a) > BigInt(b) ? a : b;
}

// Keep large timestamps decimal across JSON, browser storage, history and headers.
// A browser without source-text support must never send back a rounded watermark.
export function parsePayload(text: string) {
  return JSON.parse(text, (key: string, value: unknown, context?: { source?: string }) => {
    if ((key === 'lsn' || key.endsWith('_lsn')) && typeof value === 'number' && !Number.isSafeInteger(value)) {
      return parseLsn(context?.source ?? '');
    }
    return value;
  });
}

export async function readPayload(r: Response) {
  const body = parsePayload(await r.text());
  const owner = owners.get(r);
  owner?.session.finish(owner.requestKey);
  return body;
}
