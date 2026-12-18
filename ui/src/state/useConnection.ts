import { StudioSession, maxLsn } from '../api/session';
import type { Lsn } from '../api/types';
import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react';
import { fetchAuthMe, fetchHealth, fetchOidcConfig, fetchSchema, SimpleDbApiError } from '../api/client';
import type { AuthMeResponse, ConnectionProfile, HealthInfo, OidcPublicConfig, SchemaResponse } from '../api/types';
import { consumeOidcCallback, startOidcLogin } from '../utils/oidc';

const PROFILES_KEY = 'simpledb_studio_profiles_v1';
const ACTIVE_PROFILE_KEY = 'simpledb_studio_active_profile_v1';
const SESSION_KEYS_PREFIX = 'simpledb_studio_apikey_';

function defaultProfile(): ConnectionProfile {
  return {
    id: 'local-default',
    name: 'Current Node (Same Origin)',
    baseUrl: '',
    tenant: 'default',
    database: 'default',
    apiKey: '',
    persistApiKey: false,
    readPreference: 'auto',
    durability: 'sync',
  };
}

function loadProfiles(): ConnectionProfile[] {
  try {
    const raw = localStorage.getItem(PROFILES_KEY);
    if (!raw) return [defaultProfile()];
    const parsed = JSON.parse(raw) as ConnectionProfile[];
    if (!Array.isArray(parsed) || parsed.length === 0) return [defaultProfile()];
    return parsed.map((p) => {
      const sessionKey = sessionStorage.getItem(`${SESSION_KEYS_PREFIX}${p.id}`) ?? '';
      return {
        ...defaultProfile(),
        ...p,
        apiKey: p.persistApiKey ? (p.apiKey || sessionKey) : sessionKey,
      };
    });
  } catch {
    return [defaultProfile()];
  }
}

function saveProfiles(profiles: ConnectionProfile[]): void {
  try {
    const sanitized = profiles.map((p) => {
      if (p.apiKey) {
        sessionStorage.setItem(`${SESSION_KEYS_PREFIX}${p.id}`, p.apiKey);
      } else {
        sessionStorage.removeItem(`${SESSION_KEYS_PREFIX}${p.id}`);
      }
      return {
        ...p,
        apiKey: p.persistApiKey ? p.apiKey : '',
      };
    });
    localStorage.setItem(PROFILES_KEY, JSON.stringify(sanitized));
  } catch {
    // ignore storage errors
  }
}

export function useConnection(schemaTx?: { id: string; session: string }) {
  const [profiles, setProfiles] = useState<ConnectionProfile[]>(loadProfiles);
  const [activeProfileId, setActiveProfileId] = useState<string>(() => {
    try {
      return localStorage.getItem(ACTIVE_PROFILE_KEY) || 'local-default';
    } catch {
      return 'local-default';
    }
  });

  const profile = profiles.find((p) => p.id === activeProfileId) ?? profiles[0];
  const session = useMemo(() => new StudioSession(), [profile.id, profile.baseUrl, profile.tenant, profile.apiKey]);
  const failure = useSyncExternalStore(session.subscribe, session.failure);
  const activeProfile = useMemo(() => session.attach(profile), [profile, session]);
  const activeTxId = schemaTx?.session === session.id ? schemaTx.id : undefined;

  const [health, setHealth] = useState<HealthInfo | null>(null);
  const [healthStatus, setHealthStatus] = useState<'connecting' | 'connected' | 'disconnected'>('connecting');
  const [oidcConfig, setOidcConfig] = useState<OidcPublicConfig | null>(null);
  const [authMe, setAuthMe] = useState<AuthMeResponse | null>(null);
  const [oidcError, setOidcError] = useState<string | null>(null);
  const [schema, setSchema] = useState<SchemaResponse | null>(null);
  const [schemaLoading, setSchemaLoading] = useState(false);
  const [schemaError, setSchemaError] = useState<{ message: string; isAuth: boolean } | null>(null);
  const [asOfLsn, setAsOfLsn] = useState<Lsn | undefined>(undefined);
  const [minLsn, setMinLsn] = useState<Lsn>(0);

  const [owner, setOwner] = useState(session);
  if (owner !== session) {
    setOwner(session);
    setMinLsn(0);
    setAsOfLsn(undefined);
    setSchema(null);
    setAuthMe(null);
    setHealth(null);
  }
  const previous = useRef(session);
  useEffect(() => {
    if (previous.current !== session) previous.current.lifetime.abort();
    previous.current = session;
  }, [session]);
  const profileRef = useRef(activeProfile);
  profileRef.current = activeProfile;

  useEffect(() => {
    saveProfiles(profiles);
  }, [profiles]);

  useEffect(() => {
    try {
      localStorage.setItem(ACTIVE_PROFILE_KEY, activeProfile.id);
    } catch {
      // ignore
    }
  }, [activeProfile.id]);

  const updateActiveProfile = useCallback((patch: Partial<ConnectionProfile>) => {
    setProfiles((prev) =>
      prev.map((p) => (p.id === profileRef.current.id ? { ...p, ...patch } : p)),
    );
  }, []);

  const upsertProfile = useCallback((profile: ConnectionProfile, select = true) => {
    setProfiles((prev) => {
      const exists = prev.some((p) => p.id === profile.id);
      return exists ? prev.map((p) => (p.id === profile.id ? profile : p)) : [...prev, profile];
    });
    if (select) setActiveProfileId(profile.id);
  }, []);

  const deleteProfile = useCallback((id: string) => {
    setProfiles((prev) => {
      if (prev.length <= 1) return prev;
      const next = prev.filter((p) => p.id !== id);
      if (activeProfileId === id) {
        setActiveProfileId(next[0].id);
      }
      return next;
    });
  }, [activeProfileId]);

  const refreshHealth = useCallback(async () => {
    try {
      const info = await fetchHealth(profileRef.current);
      session.check();
      setHealth(info);
      setHealthStatus('connected');
      return info;
    } catch {
      if (session.lifetime.signal.aborted) return null;
      setHealthStatus('disconnected');
      return null;
    }
  }, [session]);

  const refreshSchema = useCallback(
    async (opts?: { database?: string; minLsnOverride?: Lsn; asOfOverride?: Lsn | null; txIdOverride?: string | null }) => {
      setSchemaLoading(true);
      setSchemaError(null);
      const prof = profileRef.current;
      const targetDb = opts?.database ?? prof.database;
      const effAsOf = opts?.asOfOverride === null ? undefined : (opts?.asOfOverride ?? asOfLsn);
      const effTx = opts?.txIdOverride === null ? undefined : (opts?.txIdOverride ?? activeTxId);
      const effMin = opts?.minLsnOverride ?? minLsn;
      try {
        const { data } = await fetchSchema(prof, {
          database: targetDb,
          asOfLsn: effAsOf,
          minLsn: BigInt(effMin) > 0n ? effMin : undefined,
          txId: effTx,
        });
        session.check();
        setSchema(data);
        if (BigInt(data.lsn) > 0n) {
          setHealth((prev) => (prev ? { ...prev, visible_lsn: maxLsn(prev.visible_lsn, data.lsn) } : prev));
        }
      } catch (err) {
        if (session.lifetime.signal.aborted) return;
        if (err instanceof SimpleDbApiError) {
          // If saved database no longer exists, gracefully fall back to default
          if (err.code === 1049 && targetDb !== 'default') {
            updateActiveProfile({ database: 'default' });
            return;
          }
          setSchemaError({
            message: err.message,
            isAuth: err.status === 401 || err.status === 403,
          });
        } else {
          setSchemaError({
            message: err instanceof Error ? err.message : String(err),
            isAuth: false,
          });
        }
      } finally {
        if (!session.lifetime.signal.aborted) setSchemaLoading(false);
      }
    },
    [asOfLsn, activeTxId, minLsn, updateActiveProfile, session],
  );

  // Consume OIDC PKCE callback (?code=...&state=...) on initial load
  useEffect(() => {
    let active = true;
    void (async () => {
      try {
        const res = await consumeOidcCallback();
        if (!active || !res) return;
        if (res.error) {
          setOidcError(res.error);
          return;
        }
        if (res.token) {
          setOidcError(null);
          const targetId = res.profileId || profileRef.current.id;
          setProfiles((prev) =>
            prev.map((p) =>
              p.id === targetId ? { ...p, authMode: 'oidc', apiKey: res.token!, persistApiKey: false } : p,
            ),
          );
          if (res.profileId) setActiveProfileId(res.profileId);
        }
      } catch (err) {
        if (active) setOidcError(err instanceof Error ? err.message : String(err));
      }
    })();
    return () => {
      active = false;
    };
  }, []);

  // Load server OIDC public config when endpoint changes
  useEffect(() => {
    const ac = new AbortController();
    fetchOidcConfig(profileRef.current, ac.signal)
      .then((cfg) => setOidcConfig(cfg))
      .catch(() => setOidcConfig(null));
    return () => ac.abort();
  }, [activeProfile.baseUrl]);

  // Load current principal & RBAC roles when credentials or tenant change
  useEffect(() => {
    const ac = new AbortController();
    fetchAuthMe(profileRef.current, ac.signal)
      .then((me) => { if (!ac.signal.aborted) setAuthMe(me); })
      .catch(() => { if (!ac.signal.aborted) setAuthMe(null); });
    return () => ac.abort();
  }, [session]);

  const startSsoLogin = useCallback(async (profileOverride?: ConnectionProfile) => {
    const target = profileOverride ?? profileRef.current;
    setOidcError(null);
    const cfg = await fetchOidcConfig(target);
    setOidcConfig(cfg);
    await startOidcLogin(cfg, target.id);
  }, []);

  const logoutSso = useCallback(() => {
    setAuthMe(null);
    setOidcError(null);
    updateActiveProfile({ apiKey: '' });
  }, [updateActiveProfile]);

  // Poll health every 5s and on profile endpoint change
  useEffect(() => {
    setHealthStatus('connecting');
    void refreshHealth();
    const timer = window.setInterval(() => {
      void refreshHealth();
    }, 5000);
    return () => window.clearInterval(timer);
  }, [activeProfile.baseUrl, refreshHealth]);

  // Reload schema whenever connection context, database, asOfLsn, or tx changes
  useEffect(() => {
    void refreshSchema();
  }, [
    activeProfile.id,
    activeProfile.baseUrl,
    activeProfile.tenant,
    activeProfile.database,
    activeProfile.apiKey,
    asOfLsn,
    activeTxId,
    refreshSchema,
  ]);

  const observeWriteLsn = useCallback((lsn: Lsn) => {
    if (!session.lifetime.signal.aborted && BigInt(lsn) > 0n) {
      setMinLsn((prev) => maxLsn(prev, lsn));
      setHealth((prev) => (prev ? { ...prev, visible_lsn: maxLsn(prev.visible_lsn, lsn) } : prev));
    }
  }, [session]);

  return {
    failure,
    sessionId: session.id,
    profiles,
    activeProfile,
    setActiveProfileId,
    updateActiveProfile,
    upsertProfile,
    deleteProfile,
    health,
    healthStatus,
    refreshHealth,
    oidcConfig,
    authMe,
    oidcError,
    startSsoLogin,
    logoutSso,
    schema,
    schemaLoading,
    schemaError,
    refreshSchema,
    asOfLsn,
    setAsOfLsn,
    minLsn,
    observeWriteLsn,
  };
}
