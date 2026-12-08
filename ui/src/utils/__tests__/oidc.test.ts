import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  base64UrlEncode,
  buildOidcAuthorizeUrl,
  computeCodeChallenge,
  consumeOidcCallback,
  decodeJwtPayloadPreview,
  generateCodeVerifier,
} from '../oidc';

describe('OIDC PKCE and JWT utilities', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('generates URL-safe PKCE verifier and deterministic SHA-256 S256 challenge', async () => {
    const v = generateCodeVerifier(48);
    expect(v.length).toBeGreaterThanOrEqual(43);
    expect(v).not.toMatch(/[+/=]/);

    // RFC 7636 Appendix B test vector
    const rfcVerifier = 'dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk';
    const challenge = await computeCodeChallenge(rfcVerifier);
    expect(challenge).toBe('E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM');
  });

  it('builds a valid OIDC authorization URL with PKCE S256 parameters and rejects non-HTTP schemes', () => {
    const url = buildOidcAuthorizeUrl({
      authorizationEndpoint: 'https://idp.example.com/oauth2/authorize',
      clientId: 'simpledb-studio',
      redirectUri: 'https://db.example.com/ui/',
      scopes: 'openid profile email',
      state: 'st_123',
      codeChallenge: 'ch_abc',
    });
    const parsed = new URL(url);
    expect(parsed.origin + parsed.pathname).toBe('https://idp.example.com/oauth2/authorize');
    expect(parsed.searchParams.get('response_type')).toBe('code');
    expect(parsed.searchParams.get('client_id')).toBe('simpledb-studio');
    expect(parsed.searchParams.get('code_challenge_method')).toBe('S256');
    expect(parsed.searchParams.get('code_challenge')).toBe('ch_abc');
    expect(parsed.searchParams.get('state')).toBe('st_123');

    expect(() =>
      buildOidcAuthorizeUrl({
        authorizationEndpoint: 'javascript:alert(1)',
        clientId: 'simpledb-studio',
        redirectUri: 'https://db.example.com/ui/',
        scopes: 'openid',
        state: 'st_123',
        codeChallenge: 'ch_abc',
      }),
    ).toThrow(/http:\/\/ or https:\/\//);
  });

  it('rejects unsolicited fragment tokens, expired PKCE state, and state mismatches', async () => {
    const store = new Map<string, string>();
    const replaceState = vi.fn();
    vi.stubGlobal('sessionStorage', {
      getItem: (k: string) => store.get(k) ?? null,
      setItem: (k: string, v: string) => store.set(k, v),
      removeItem: (k: string) => store.delete(k),
    });
    vi.stubGlobal('document', { title: 'SimpleDB Studio' });

    // 1. Unsolicited fragment token must be rejected (no CSRF token injection)
    vi.stubGlobal('window', {
      location: { search: '', hash: '#id_token=attacker.jwt.sig', pathname: '/ui/' },
      history: { replaceState },
    });
    const fragRes = await consumeOidcCallback();
    expect(fragRes?.token).toBeUndefined();
    expect(fragRes?.error).toMatch(/Implicit\/fragment OIDC tokens are disabled/);

    // 2. Expired PKCE session (>10m old) must be rejected
    store.set(
      'simpledb_studio_oidc_pkce_v1',
      JSON.stringify({
        state: 'st_ok',
        verifier: 'v_ok',
        profileId: 'p1',
        tokenEndpoint: 'https://idp.example.com/token',
        clientId: 'cid',
        redirectUri: 'https://db.example.com/ui/',
        createdAt: Date.now() - 11 * 60 * 1000,
      }),
    );
    vi.stubGlobal('window', {
      location: { search: '?code=abc&state=st_ok', hash: '', pathname: '/ui/' },
      history: { replaceState },
    });
    const expRes = await consumeOidcCallback();
    expect(expRes?.token).toBeUndefined();
    expect(expRes?.error).toMatch(/expired/i);

    // 3. Mismatched state must be rejected
    store.set(
      'simpledb_studio_oidc_pkce_v1',
      JSON.stringify({
        state: 'st_expected',
        verifier: 'v_ok',
        profileId: 'p1',
        tokenEndpoint: 'https://idp.example.com/token',
        clientId: 'cid',
        redirectUri: 'https://db.example.com/ui/',
        createdAt: Date.now(),
      }),
    );
    vi.stubGlobal('window', {
      location: { search: '?code=abc&state=st_wrong', hash: '', pathname: '/ui/' },
      history: { replaceState },
    });
    const mismatchRes = await consumeOidcCallback();
    expect(mismatchRes?.token).toBeUndefined();
    expect(mismatchRes?.error).toMatch(/state mismatch/i);

    vi.unstubAllGlobals();
  });

  it('decodes JWT payload preview safely and rejects malformed tokens', () => {
    const hdr = base64UrlEncode(new TextEncoder().encode(JSON.stringify({ alg: 'HS256' })));
    const pay = base64UrlEncode(
      new TextEncoder().encode(JSON.stringify({ sub: 'alice', email: 'alice@corp.io', exp: 2000000000 })),
    );
    const preview = decodeJwtPayloadPreview(`${hdr}.${pay}.sig`);
    expect(preview).toEqual({ sub: 'alice', email: 'alice@corp.io', exp: 2000000000, iss: undefined });
    expect(decodeJwtPayloadPreview('not-a-jwt')).toBeNull();
  });
});
