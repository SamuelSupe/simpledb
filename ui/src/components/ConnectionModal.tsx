import { Modal } from './Modal';
import React, { useState } from 'react';
import { CheckCircle2, Eye, EyeOff, KeyRound, LogIn, LogOut, Plus, ShieldCheck, Trash2, X, XCircle } from 'lucide-react';
import { fetchHealth, fetchOidcConfig } from '../api/client';
import type { AuthMeResponse, AuthMode, ConnectionProfile, Durability, OidcPublicConfig, ReadPreference } from '../api/types';
import { useI18n } from '../i18n';
import { decodeJwtPayloadPreview } from '../utils/oidc';

interface ConnectionModalProps {
  open: boolean;
  profiles: ConnectionProfile[];
  activeProfile: ConnectionProfile;
  oidcConfig: OidcPublicConfig | null;
  authMe: AuthMeResponse | null;
  oidcError: string | null;
  onStartSsoLogin: (profile: ConnectionProfile) => Promise<void>;
  onLogoutSso: () => void;
  onClose: () => void;
  onSelectProfile: (id: string) => void;
  onSaveProfile: (profile: ConnectionProfile) => void;
  onDeleteProfile: (id: string) => void;
}

export const ConnectionModal: React.FC<ConnectionModalProps> = ({
  open,
  profiles,
  activeProfile,
  oidcConfig,
  authMe,
  oidcError,
  onStartSsoLogin,
  onLogoutSso,
  onClose,
  onSelectProfile,
  onSaveProfile,
  onDeleteProfile,
}) => {
  const { t } = useI18n();
  const [draft, setDraft] = useState<ConnectionProfile>(activeProfile);
  const [showKey, setShowKey] = useState(false);
  const [testing, setTesting] = useState(false);
  const [ssoBusy, setSsoBusy] = useState(false);
  const [draftOidc, setDraftOidc] = useState<OidcPublicConfig | null>(oidcConfig);
  const [testResult, setTestResult] = useState<{ ok: boolean; msg: string } | null>(null);

  React.useEffect(() => {
    setShowKey(false);
    if (open) {
      setDraft(activeProfile);
      setDraftOidc(oidcConfig);
      setTestResult(oidcError ? { ok: false, msg: oidcError } : null);
    }
  }, [open, activeProfile, oidcConfig, oidcError]);

  React.useEffect(() => {
    if (!open) return;
    const ac = new AbortController();
    fetchOidcConfig(draft, ac.signal)
      .then((cfg) => setDraftOidc(cfg))
      .catch(() => setDraftOidc(null));
    return () => ac.abort();
  }, [open, draft.baseUrl]);

  if (!open) return null;

  const handleSelectExisting = (p: ConnectionProfile) => {
    setShowKey(false);
    setDraft(p);
    onSelectProfile(p.id);
    setTestResult(null);
  };

  const handleNewProfile = () => {
    const id = `prof_${Date.now().toString(36)}`;
    const fresh: ConnectionProfile = {
      id,
      name: `SimpleDB #${profiles.length + 1}`,
      baseUrl: 'http://127.0.0.1:8000',
      tenant: 'default',
      database: 'default',
      apiKey: '',
      persistApiKey: false,
      readPreference: 'auto',
      durability: 'sync',
    };
    setShowKey(false);
    setDraft(fresh);
    setTestResult(null);
  };

  const handleTest = async () => {
    setTesting(true);
    setTestResult(null);
    try {
      const info = await fetchHealth(draft);
      setTestResult({
        ok: true,
        msg: `${t('testSuccess')}: ${info.role.toUpperCase()} · LSN ${info.visible_lsn}${info.cell_id ? ` · ${info.cell_id}` : ''}`,
      });
    } catch (err) {
      setTestResult({
        ok: false,
        msg: `${t('testFailed')}: ${err instanceof Error ? err.message : String(err)}`,
      });
    } finally {
      setTesting(false);
    }
  };

  const authMode: AuthMode = draft.authMode ?? 'api_key';
  const jwtPreview = authMode === 'oidc' && draft.apiKey ? decodeJwtPayloadPreview(draft.apiKey) : null;

  const handleSsoClick = async () => {
    setSsoBusy(true);
    setTestResult(null);
    try {
      const normalized: ConnectionProfile = {
        ...draft,
        authMode: 'oidc',
        name: draft.name.trim() || 'SimpleDB Node',
        tenant: draft.tenant.trim() || 'default',
        database: draft.database.trim() || 'default',
        baseUrl: draft.baseUrl.trim(),
      };
      onSaveProfile(normalized);
      await onStartSsoLogin(normalized);
    } catch (err) {
      setTestResult({
        ok: false,
        msg: err instanceof Error ? err.message : String(err),
      });
    } finally {
      setSsoBusy(false);
    }
  };

  const handleSave = (e: React.FormEvent) => {
    e.preventDefault();
    onSaveProfile({
      ...draft,
      name: draft.name.trim() || 'SimpleDB Node',
      tenant: draft.tenant.trim() || 'default',
      database: draft.database.trim() || 'default',
      baseUrl: draft.baseUrl.trim(),
    });
    onClose();
  };

  return (
    <Modal label={t('connectionSettings')} onClose={onClose}>
      <div
        className="w-full max-w-2xl rounded-xl border shadow-2xl overflow-hidden flex flex-col max-h-[88dvh]"
        style={{
          backgroundColor: 'var(--bg-surface)',
          borderColor: 'var(--border-strong)',
        }}
      >
        {/* Header */}
        <div
          className="flex items-center justify-between px-5 py-3.5 border-b"
          style={{ borderColor: 'var(--border-subtle)' }}
        >
          <h2 className="text-[14px] font-semibold" style={{ color: 'var(--text-primary)' }}>
            {t('connectionSettings')}
          </h2>
          <button
            type="button"
            onClick={onClose}
            title={t('close')}
            className="p-1 rounded hover:bg-[var(--bg-hover)]"
            style={{ color: 'var(--text-secondary)' }}
          >
            <X className="w-4 h-4" />
          </button>
        </div>

        {/* Body */}
        <div className="flex flex-1 flex-col sm:flex-row min-h-0 overflow-hidden">
          {/* Left profile list */}
          <div
            className="sm:w-52 max-sm:max-h-32 shrink-0 max-sm:border-b sm:border-r p-2.5 flex flex-col gap-1 overflow-y-auto"
            style={{
              backgroundColor: 'var(--bg-panel)',
              borderColor: 'var(--border-subtle)',
            }}
          >
            <div className="flex items-center justify-between px-1.5 pb-1.5">
              <span className="text-[11px] font-semibold uppercase tracking-wider" style={{ color: 'var(--text-muted)' }}>
                {t('profiles')}
              </span>
              <button
                type="button"
                onClick={handleNewProfile}
                title={t('newProfile')}
                className="p-1 rounded hover:bg-[var(--bg-hover)]"
                style={{ color: 'var(--accent-text)' }}
              >
                <Plus className="w-3.5 h-3.5" />
              </button>
            </div>
            {profiles.map((p) => {
              const selected = draft.id === p.id;
              return (
                <div
                  key={p.id}
                  onClick={() => handleSelectExisting(p)}
                  className="group flex items-center justify-between px-2.5 py-2 rounded-md cursor-pointer text-[12px] transition-colors"
                  style={{
                    backgroundColor: selected ? 'var(--accent-soft)' : 'transparent',
                    color: selected ? 'var(--accent-text)' : 'var(--text-primary)',
                  }}
                >
                  <button type="button" aria-pressed={selected} className="flex-1 text-left truncate font-medium" title={p.name}>{p.name}</button>
                  {profiles.length > 1 && (
                    <button
                      type="button"
                      onClick={(e) => {
                        e.stopPropagation();
                        onDeleteProfile(p.id);
                      }}
                      title={`${t('delete')} · ${p.name}`}
                      className="sidebar-action opacity-0 group-hover:opacity-100 focus-visible:opacity-100 p-0.5 rounded hover:bg-black/15"
                      style={{ color: 'var(--rose)' }}
                    >
                      <Trash2 className="w-3 h-3" />
                    </button>
                  )}
                </div>
              );
            })}
          </div>

          {/* Right form */}
          <form onSubmit={handleSave} className="flex-1 min-w-0 px-4 sm:px-5 pt-4 overflow-y-auto flex flex-col gap-3.5">
            <div>
              <label className="block text-[12px] font-medium mb-1" style={{ color: 'var(--text-secondary)' }}>
                {t('profileName')}
              </label>
              <input
                type="text"
                value={draft.name}
                onChange={(e) => setDraft({ ...draft, name: e.target.value })}
                className="w-full px-3 py-1.5 rounded-md border text-[13px] outline-none focus:border-[var(--focus)]"
                style={{
                  backgroundColor: 'var(--bg-input)',
                  borderColor: 'var(--border-strong)',
                  color: 'var(--text-primary)',
                }}
              />
            </div>

            <div>
              <label className="block text-[12px] font-medium mb-1" style={{ color: 'var(--text-secondary)' }}>
                {t('endpointUrl')}
              </label>
              <input
                type="text"
                value={draft.baseUrl}
                onChange={(e) => setDraft({ ...draft, baseUrl: e.target.value })}
                placeholder={window.location.origin}
                className="w-full px-3 py-1.5 rounded-md border text-[12px] font-mono-code outline-none focus:border-[var(--focus)]"
                style={{
                  backgroundColor: 'var(--bg-input)',
                  borderColor: 'var(--border-strong)',
                  color: 'var(--text-primary)',
                }}
              />
            </div>

            <div className="grid grid-cols-1 min-[460px]:grid-cols-2 items-end gap-3">
              <div>
                <label className="block text-[12px] font-medium mb-1" style={{ color: 'var(--text-secondary)' }}>
                  {t('tenantSlug')}
                </label>
                <input
                  type="text"
                  value={draft.tenant}
                  onChange={(e) => setDraft({ ...draft, tenant: e.target.value })}
                  className="w-full px-3 py-1.5 rounded-md border text-[12px] font-mono-code outline-none focus:border-[var(--focus)]"
                  style={{
                    backgroundColor: 'var(--bg-input)',
                    borderColor: 'var(--border-strong)',
                    color: 'var(--text-primary)',
                  }}
                />
              </div>
              <div>
                <label className="block text-[12px] font-medium mb-1" style={{ color: 'var(--text-secondary)' }}>
                  {t('defaultDatabase')}
                </label>
                <input
                  type="text"
                  value={draft.database}
                  onChange={(e) => setDraft({ ...draft, database: e.target.value })}
                  className="w-full px-3 py-1.5 rounded-md border text-[12px] font-mono-code outline-none focus:border-[var(--focus)]"
                  style={{
                    backgroundColor: 'var(--bg-input)',
                    borderColor: 'var(--border-strong)',
                    color: 'var(--text-primary)',
                  }}
                />
              </div>
            </div>

            <div>
              <div className="flex flex-wrap items-center justify-between gap-1.5 mb-1.5">
                <label className="block text-[11px] font-medium" style={{ color: 'var(--text-secondary)' }}>
                  {t('authMethod')}
                </label>
                <div
                  className="inline-flex rounded-md border p-0.5 text-[11px]"
                  style={{ backgroundColor: 'var(--bg-panel)', borderColor: 'var(--border-subtle)' }}
                >
                  <button
                    type="button"
                    onClick={() => setDraft({ ...draft, authMode: 'api_key' })}
                    className="flex items-center gap-1 px-2 py-0.5 rounded transition-colors"
                    style={
                      authMode === 'api_key'
                        ? { backgroundColor: 'var(--accent)', color: 'var(--on-accent)' }
                        : { color: 'var(--text-secondary)' }
                    }
                  >
                    <KeyRound className="w-3 h-3" />
                    <span>{t('authModeApiKey')}</span>
                  </button>
                  <button
                    type="button"
                    onClick={() => setDraft({ ...draft, authMode: 'oidc' })}
                    className="flex items-center gap-1 px-2 py-0.5 rounded transition-colors"
                    style={
                      authMode === 'oidc'
                        ? { backgroundColor: 'var(--accent)', color: 'var(--on-accent)' }
                        : { color: 'var(--text-secondary)' }
                    }
                  >
                    <ShieldCheck className="w-3 h-3" />
                    <span>{t('authModeOidc')}</span>
                  </button>
                </div>
              </div>

              {authMode === 'oidc' && (
                <div
                  className="mb-2.5 p-3 rounded-md border flex flex-col gap-2"
                  style={{ backgroundColor: 'var(--bg-panel)', borderColor: 'var(--border-subtle)' }}
                >
                  {draftOidc?.enabled ? (
                    <>
                      <div className="text-[11px] font-mono-code truncate" style={{ color: 'var(--text-secondary)' }}>
                        {t('oidcIssuer')}: {draftOidc.issuer || '(HS256 / Static JWKS)'}
                      </div>
                      <div className="flex items-center gap-2">
                        {draftOidc.authorization_endpoint && draftOidc.client_id && (
                          <button
                            type="button"
                            disabled={ssoBusy}
                            onClick={() => void handleSsoClick()}
                            className="primary flex items-center gap-1.5 px-3 py-1.5 rounded-md text-[12px] font-medium disabled:opacity-50"
                          >
                            <LogIn className="w-3.5 h-3.5" />
                            <span>{ssoBusy ? '...' : t('oidcSignIn')}</span>
                          </button>
                        )}
                        {draft.apiKey && (
                          <button
                            type="button"
                            onClick={() => {
                              setDraft({ ...draft, apiKey: '' });
                              onLogoutSso();
                            }}
                            className="flex items-center gap-1 px-2.5 py-1.5 rounded-md border text-[11px] hover:bg-[var(--bg-hover)]"
                            style={{ borderColor: 'var(--border-strong)', color: 'var(--rose)' }}
                          >
                            <LogOut className="w-3.5 h-3.5" />
                            <span>{t('oidcSignOut')}</span>
                          </button>
                        )}
                      </div>
                    </>
                  ) : (
                    <div className="text-[11px]" style={{ color: 'var(--text-muted)' }}>
                      {t('oidcNotEnabled')}
                    </div>
                  )}
                  {(authMe?.authenticated || jwtPreview) && (
                    <div className="text-[11px] font-mono-code flex flex-wrap items-center gap-1.5" style={{ color: 'var(--emerald)' }}>
                      <ShieldCheck className="w-3.5 h-3.5 shrink-0" />
                      <span>
                        {t('signedInAs')}: {authMe?.principal ?? jwtPreview?.email ?? jwtPreview?.sub ?? 'JWT'}
                      </span>
                      {authMe?.rbac_roles && authMe.rbac_roles.length > 0 && (
                        <span className="px-1.5 py-0.2 rounded bg-black/15">
                          [{authMe.rbac_roles.join(', ')}]
                        </span>
                      )}
                    </div>
                  )}
                </div>
              )}

              <label className="block text-[12px] font-medium mb-1" style={{ color: 'var(--text-secondary)' }}>
                {authMode === 'oidc' ? t('jwtToken') : t('apiKey')}
              </label>
              <div className="relative">
                <input
                  type={showKey ? 'text' : 'password'}
                  value={draft.apiKey}
                  onChange={(e) => setDraft({ ...draft, apiKey: e.target.value })}
                  placeholder={authMode === 'oidc' ? t('jwtTokenHint') : t('apiKeyHint')}
                  className="w-full pl-3 pr-9 py-1.5 rounded-md border text-[12px] font-mono-code outline-none focus:border-[var(--focus)]"
                  style={{
                    backgroundColor: 'var(--bg-input)',
                    borderColor: 'var(--border-strong)',
                    color: 'var(--text-primary)',
                  }}
                />
                <button
                  type="button"
                  title={t(showKey ? 'hideCredential' : 'showCredential')}
                  aria-pressed={showKey}
                  onClick={() => setShowKey((s) => !s)}
                  className="absolute right-2 top-1/2 -translate-y-1/2 p-1 rounded hover:bg-[var(--bg-hover)]"
                  style={{ color: 'var(--text-muted)' }}
                >
                  {showKey ? <EyeOff className="w-3.5 h-3.5" /> : <Eye className="w-3.5 h-3.5" />}
                </button>
              </div>
              <label className="mt-2 flex items-center gap-2 text-[11px] cursor-pointer" style={{ color: 'var(--text-muted)' }}>
                <input
                  type="checkbox"
                  checked={draft.persistApiKey}
                  onChange={(e) => setDraft({ ...draft, persistApiKey: e.target.checked })}
                  className="rounded"
                />
                <span>{t('persistApiKey')}</span>
              </label>
            </div>

            <div>
              <label className="block text-[12px] font-medium mb-1" style={{ color: 'var(--text-secondary)' }}>
                {t('statementTimeoutMs')}
              </label>
              <input
                type="number"
                min={0}
                value={draft.timeoutMs ?? ''}
                onChange={(e) => {
                  const v = e.target.value.trim();
                  setDraft({ ...draft, timeoutMs: v === '' ? undefined : Math.max(0, Number(v) || 0) });
                }}
                placeholder="30000"
                className="w-full px-3 py-1.5 rounded-md border text-[12px] font-mono-code outline-none focus:border-[var(--focus)]"
                style={{
                  backgroundColor: 'var(--bg-input)',
                  borderColor: 'var(--border-strong)',
                  color: 'var(--text-primary)',
                }}
              />
            </div>

            <div className="grid grid-cols-1 min-[460px]:grid-cols-2 items-end gap-3">
              <div>
                <label className="block text-[12px] font-medium mb-1" style={{ color: 'var(--text-secondary)' }}>
                  {t('readPreference')}
                </label>
                <select
                  value={draft.readPreference}
                  onChange={(e) => setDraft({ ...draft, readPreference: e.target.value as ReadPreference })}
                  className="w-full px-2.5 py-1.5 rounded-md border text-[12px] outline-none focus:border-[var(--focus)]"
                  style={{
                    backgroundColor: 'var(--bg-input)',
                    borderColor: 'var(--border-strong)',
                    color: 'var(--text-primary)',
                  }}
                >
                  <option value="auto">auto (RYW read/write split)</option>
                  <option value="primary">primary</option>
                  <option value="replica_prefer">replica_prefer</option>
                  <option value="replica">replica (strict)</option>
                </select>
              </div>
              <div>
                <label className="block text-[12px] font-medium mb-1" style={{ color: 'var(--text-secondary)' }}>
                  {t('durability')}
                </label>
                <select
                  value={draft.durability}
                  onChange={(e) => setDraft({ ...draft, durability: e.target.value as Durability })}
                  className="w-full px-2.5 py-1.5 rounded-md border text-[12px] outline-none focus:border-[var(--focus)]"
                  style={{
                    backgroundColor: 'var(--bg-input)',
                    borderColor: 'var(--border-strong)',
                    color: 'var(--text-primary)',
                  }}
                >
                  <option value="sync">sync (Group Commit WAL)</option>
                  <option value="async">async (Low Latency)</option>
                </select>
              </div>
            </div>

            <div className="sticky bottom-0 mt-auto flex flex-wrap items-center justify-between gap-2 border-t py-3"
              style={{ backgroundColor: 'var(--bg-surface)', borderColor: 'var(--border-subtle)' }}>
              {testResult && (
                <div
                  role="status"
                  className="w-full max-h-24 overflow-auto flex items-center gap-2 px-3 py-2 rounded-md text-[12px]"
                  style={{
                    backgroundColor: testResult.ok ? 'var(--emerald-soft)' : 'var(--rose-soft)',
                    color: testResult.ok ? 'var(--emerald)' : 'var(--rose)',
                  }}
                >
                  {testResult.ok ? <CheckCircle2 className="w-4 h-4 shrink-0" /> : <XCircle className="w-4 h-4 shrink-0" />}
                  <span className="font-mono-code text-[11px] break-all">{testResult.msg}</span>
                </div>
              )}
              <button
                type="button"
                disabled={testing}
                onClick={handleTest}
                className="px-3 py-1.5 rounded-md border text-[12px] font-medium transition-colors hover:bg-[var(--bg-hover)] disabled:opacity-50"
                style={{
                  borderColor: 'var(--border-strong)',
                  color: 'var(--text-primary)',
                }}
              >
                {testing ? '...' : t('testConnection')}
              </button>
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  onClick={onClose}
                  className="px-3.5 py-1.5 rounded-md text-[12px] hover:bg-[var(--bg-hover)]"
                  style={{ color: 'var(--text-secondary)' }}
                >
                  {t('cancel')}
                </button>
                <button
                  type="submit"
                  className="primary px-4 py-1.5 rounded-md text-[12px] font-medium"
                >
                  {t('save')}
                </button>
              </div>
            </div>
          </form>
        </div>
      </div>
    </Modal>
  );
};
