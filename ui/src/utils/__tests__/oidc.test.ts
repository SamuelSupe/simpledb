import { describe, expect, it } from 'vitest';
import {
  base64UrlEncode,
  buildOidcAuthorizeUrl,
  computeCodeChallenge,
  decodeJwtPayloadPreview,
  generateCodeVerifier,
} from '../oidc';

describe('OIDC PKCE and JWT utilities', () => {
  it('generates URL-safe PKCE verifier and deterministic SHA-256 S256 challenge', async () => {
    const v = generateCodeVerifier(48);
    expect(v.length).toBeGreaterThanOrEqual(43);
    expect(v).not.toMatch(/[+/=]/);

    // RFC 7636 Appendix B test vector
    const rfcVerifier = 'dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk';
    const challenge = await computeCodeChallenge(rfcVerifier);
    expect(challenge).toBe('E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM');
  });

  it('builds a valid OIDC authorization URL with PKCE S256 parameters', () => {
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
