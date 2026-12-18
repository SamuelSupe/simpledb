import { afterEach, expect, it, vi } from 'vitest';
import { commitTx, executeQuery, fetchHealth, streamQuery } from './client';
import { GenerationMismatch, StudioSession, parseLsn, parsePayload } from './session';
import type { ConnectionProfile } from './types';

const profile: ConnectionProfile = {
  id: 'test', name: 'test', baseUrl: '', database: 'default', tenant: 'default',
  apiKey: '', persistApiKey: false, durability: 'sync', readPreference: 'auto',
};
const uuid = '415beb65-3801-4cdf-8f50-7a9ed08f331e';
const high = '471234935382867969';
function response(body: string, generation: number, status = 200) {
  return new Response(body, {status, headers: {
    'X-DB-Cluster-UUID': uuid,
    'X-DB-Generation': String(generation),
    'X-DB-LSN': high,
  }});
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>(r => {resolve = r;});
  return {promise, resolve};
}
afterEach(() => { vi.unstubAllGlobals(); });

it('binds once, retires a pending commit and ignores a delayed response after reconnect', async () => {
  let gen = 1, requests = 0, discoveries = 0;
  const delayed = deferred<Response>();
  const started = deferred<void>();
  vi.stubGlobal('fetch', async (url: string, init: RequestInit) => {
    if (url === '/v1/identity') {
      discoveries++;
      return response(JSON.stringify({cluster_uuid: uuid, generation: gen}), gen);
    }
    requests++;
    const h = new Headers(init.headers);
    expect(h.get('X-DB-Cluster-UUID')).toBe(uuid);
    expect(h.get('X-DB-Generation')).toBe(String(gen));
    if (url === '/v1/tx/commit') {
      expect(h.get('idempotency-key')).toBeTruthy();
      gen++;
      return response('{"error":{"code":"GENERATION_MISMATCH"}}', gen, 409);
    }
    if (gen === 1) {
      expect(h.get('X-DB-Min-LSN')).toBe(high);
      started.resolve();
      return delayed.promise;
    }
    expect(h.has('X-DB-Min-LSN')).toBe(false);
    return response('{"lsn":7}', gen);
  });
  const session = new StudioSession();
  const first = session.attach(profile);
  const late = executeQuery(first, {sql:'SELECT 1'}, {minLsn:high});
  await started.promise;
  await expect(commitTx(first,'old')).rejects.toBeInstanceOf(GenerationMismatch);
  expect(session.failure()?.keys.length).toBeGreaterThan(0);
  await expect(fetchHealth(first)).rejects.toBeInstanceOf(GenerationMismatch);
  const next = new StudioSession().attach(profile);
  expect((await executeQuery(next, {sql:'SELECT 7'})).data.lsn).toBe(7);
  delayed.resolve(response('{"lsn":' + high + '}',1));
  await expect(late).rejects.toBeInstanceOf(GenerationMismatch);
  expect([discoveries, requests]).toEqual([2,3]);
});

it('stops an open stream when polling detects a change', async () => {
  const s = new StudioSession();
  const p = s.attach(profile);
  let push!: ReadableStreamDefaultController<Uint8Array>;
  const stream = new ReadableStream<Uint8Array>({start(controller) {push = controller;}});
  vi.stubGlobal('fetch', async (url: string) => {
    if (url === '/v1/identity') return response(JSON.stringify({cluster_uuid: uuid, generation:1}),1);
    if (url === '/v1/health') return response('{}',2);
    return new Response(stream,{headers:response('',1).headers});
  });
  const onDone = vi.fn();
  const onRows = vi.fn();
  const header = deferred<void>();
  const run = streamQuery(p, {sql:'SELECT 1'}, {}, {
    onHeader: () => header.resolve(), onRows, onDone,
  });
  push.enqueue(new TextEncoder().encode('{"lsn":7}\n'));
  await header.promise;
  await expect(fetchHealth(p)).rejects.toBeInstanceOf(GenerationMismatch);
  push.enqueue(new TextEncoder().encode('[1]\n'));
  await expect(run).rejects.toBeInstanceOf(GenerationMismatch);
  expect(onDone).not.toHaveBeenCalled();
  expect(onRows).not.toHaveBeenCalled();
});

it('preserves 64-bit positions and rejects overflow', () => {
  expect(parsePayload('{"commit_lsn":' + high + '}').commit_lsn).toBe(high);
  expect(parseLsn('7')).toBe(7);
  expect(() => parseLsn('18446744073709551616')).toThrow();
});

it('preserves the commit key when the bound endpoint itself reports retirement', async () => {
  const session = new StudioSession();
  const first = session.attach(profile);
  let key: string | null = null;
  vi.stubGlobal('fetch', async (url: string, init: RequestInit) => {
    if (url === '/v1/identity') return response(JSON.stringify({cluster_uuid: uuid, generation: 1}), 1);
    key = new Headers(init.headers).get('idempotency-key');
    return response('{"error":{"code":"GENERATION_MISMATCH"}}', 1, 409);
  });
  await expect(commitTx(first,'pending')).rejects.toBeInstanceOf(GenerationMismatch);
  expect(key).toBeTruthy();
  expect(session.failure()?.keys).toEqual([key]);
});
