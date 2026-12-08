import type { OidcPublicConfig } from '../api/types';

const PKCE_STATE_KEY = 'simpledb_studio_oidc_pkce_v1';

interface StoredPkceState {
  state: string;
  verifier: string;
  profileId: string;
  tokenEndpoint: string;
  clientId: string;
  redirectUri: string;
  createdAt: number;
}

export function base64UrlEncode(bytes: Uint8Array): string {
  let binary = '';
  for (let i = 0; i < bytes.length; i++) {
    binary += String.fromCharCode(bytes[i]);
  }
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

export function generateCodeVerifier(byteLen = 48): string {
  const bytes = new Uint8Array(byteLen);
  crypto.getRandomValues(bytes);
  return base64UrlEncode(bytes);
}

export async function computeCodeChallenge(verifier: string): Promise<string> {
  const data = new TextEncoder().encode(verifier);
  const digest = await crypto.subtle.digest('SHA-256', data);
  return base64UrlEncode(new Uint8Array(digest));
}

export function buildOidcAuthorizeUrl(params: {
  authorizationEndpoint: string;
  clientId: string;
  redirectUri: string;
  scopes: string;
  state: string;
  codeChallenge: string;
}): string {
  const url = new URL(params.authorizationEndpoint);
  url.searchParams.set('response_type', 'code');
  url.searchParams.set('client_id', params.clientId);
  url.searchParams.set('redirect_uri', params.redirectUri);
  url.searchParams.set('scope', params.scopes || 'openid profile email');
  url.searchParams.set('state', params.state);
  url.searchParams.set('code_challenge', params.codeChallenge);
  url.searchParams.set('code_challenge_method', 'S256');
  return url.toString();
}

export async function startOidcLogin(config: OidcPublicConfig, profileId: string): Promise<void> {
  if (!config.enabled || !config.authorization_endpoint || !config.client_id) {
    throw new Error('OIDC authorization_endpoint and client_id must be configured on the server');
  }
  const verifier = generateCodeVerifier();
  const state = generateCodeVerifier(24);
  const challenge = await computeCodeChallenge(verifier);
  const redirectUri = `${window.location.origin}${window.location.pathname}`;
  const stored: StoredPkceState = {
    state,
    verifier,
    profileId,
    tokenEndpoint: config.token_endpoint ?? '',
    clientId: config.client_id,
    redirectUri,
    createdAt: Date.now(),
  };
  sessionStorage.setItem(PKCE_STATE_KEY, JSON.stringify(stored));
  const authUrl = buildOidcAuthorizeUrl({
    authorizationEndpoint: config.authorization_endpoint,
    clientId: config.client_id,
    redirectUri,
    scopes: config.scopes,
    state,
    codeChallenge: challenge,
  });
  window.location.assign(authUrl);
}

export interface OidcCallbackOutcome {
  profileId?: string;
  token?: string;
  error?: string;
}

export async function consumeOidcCallback(): Promise<OidcCallbackOutcome | null> {
  const search = new URLSearchParams(window.location.search);
  const hash = new URLSearchParams(window.location.hash.replace(/^#/, ''));

  const oauthErr = search.get('error') ?? hash.get('error');
  if (oauthErr) {
    const desc = search.get('error_description') ?? hash.get('error_description') ?? oauthErr;
    window.history.replaceState({}, document.title, window.location.pathname);
    return { error: `OIDC login failed: ${desc}` };
  }

  // Implicit / fragment token fallback (if IdP returns id_token or access_token in fragment)
  const fragToken = hash.get('id_token') ?? hash.get('access_token');
  if (fragToken) {
    const rawState = sessionStorage.getItem(PKCE_STATE_KEY);
    sessionStorage.removeItem(PKCE_STATE_KEY);
    const parsed = rawState ? (JSON.parse(rawState) as StoredPkceState) : null;
    window.history.replaceState({}, document.title, window.location.pathname);
    return { profileId: parsed?.profileId, token: fragToken };
  }

  const code = search.get('code');
  const state = search.get('state');
  if (!code || !state) return null;

  const rawStored = sessionStorage.getItem(PKCE_STATE_KEY);
  sessionStorage.removeItem(PKCE_STATE_KEY);
  window.history.replaceState({}, document.title, window.location.pathname);

  if (!rawStored) {
    return { error: 'OIDC PKCE session expired or missing; please retry SSO login' };
  }
  const stored = JSON.parse(rawStored) as StoredPkceState;
  if (stored.state !== state) {
    return { error: 'OIDC state mismatch (possible CSRF); login rejected' };
  }
  if (!stored.tokenEndpoint) {
    return { error: 'OIDC token_endpoint is not configured on the server' };
  }

  const body = new URLSearchParams({
    grant_type: 'authorization_code',
    code,
    redirect_uri: stored.redirectUri,
    client_id: stored.clientId,
    code_verifier: stored.verifier,
  });
  const resp = await fetch(stored.tokenEndpoint, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: body.toString(),
  });
  if (!resp.ok) {
    const text = await resp.text().catch(() => '');
    return { error: `OIDC token exchange failed (HTTP ${resp.status}): ${text || resp.statusText}` };
  }
  const data = (await resp.json()) as { id_token?: string; access_token?: string };
  const token = data.id_token || data.access_token;
  if (!token) {
    return { error: 'OIDC token response did not include id_token or access_token' };
  }
  return { profileId: stored.profileId, token };
}

export interface JwtPreview {
  sub?: string;
  email?: string;
  exp?: number;
  iss?: string;
}

export function decodeJwtPayloadPreview(token: string): JwtPreview | null {
  const parts = token.trim().split('.');
  if (parts.length !== 3) return null;
  try {
    const b64 = parts[1].replace(/-/g, '+').replace(/_/g, '/');
    const padded = b64 + '='.repeat((4 - (b64.length % 4)) % 4);
    const json = atob(padded);
    const obj = JSON.parse(json) as Record<string, unknown>;
    return {
      sub: typeof obj.sub === 'string' ? obj.sub : undefined,
      email: typeof obj.email === 'string' ? obj.email : undefined,
      exp: typeof obj.exp === 'number' ? obj.exp : undefined,
      iss: typeof obj.iss === 'string' ? obj.iss : undefined,
    };
  } catch {
    return null;
  }
}
