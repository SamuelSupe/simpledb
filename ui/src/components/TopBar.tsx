import { usePopover } from './usePopover';
import { maxLsn, parseLsn } from '../api/session';
import type { Lsn } from '../api/types';
import React, { useEffect, useState } from 'react';
import {
  BookOpen,
  ChevronDown,
  Clock,
  Database,
  Globe,
  Keyboard,
  Layers,
  LogOut,
  Moon,
  PanelLeft,
  Settings2,
  ShieldCheck,
  Sun,
  X,
} from 'lucide-react';
import type { AuthMeResponse, ConnectionProfile, HealthInfo } from '../api/types';
import { useI18n } from '../i18n';
import type { Theme } from '../state/useTheme';

interface TopBarProps {
  profile: ConnectionProfile;
  health: HealthInfo | null;
  authMe?: AuthMeResponse | null;
  databases: string[];
  asOfLsn?: Lsn;
  minLsn: Lsn;
  recentLsns: { lsn: Lsn; time: string }[];
  sidebarOpen: boolean;
  theme: Theme;
  onToggleSidebar: () => void;
  onSelectDatabase: (db: string) => void;
  onChangeAsOfLsn: (lsn: Lsn | undefined) => void;
  onOpenConnectionModal: () => void;
  onLogoutSso?: () => void;
  onOpenShortcuts: () => void;
  onToggleTheme: () => void;
}

export const TopBar: React.FC<TopBarProps> = ({
  profile,
  health,
  authMe,
  databases,
  asOfLsn,
  minLsn,
  recentLsns,
  sidebarOpen,
  theme,
  onToggleSidebar,
  onSelectDatabase,
  onChangeAsOfLsn,
  onOpenConnectionModal,
  onLogoutSso,
  onOpenShortcuts,
  onToggleTheme,
}) => {
  const { t, toggleLang } = useI18n();
  const { ref: ttRef, open: ttOpen, setOpen: setTtOpen } = usePopover();
  const [ttInput, setTtInput] = useState(asOfLsn !== undefined ? String(asOfLsn) : '');

  useEffect(() => {
    setTtInput(asOfLsn !== undefined ? String(asOfLsn) : '');
  }, [asOfLsn]);

  const dbOptions = databases.includes(profile.database)
    ? databases
    : [profile.database, ...databases];

  let requestedLsn: Lsn | undefined;
  let invalidLsn = false;
  const trimmed = ttInput.trim();
  if (trimmed) {
    try {
      requestedLsn = parseLsn(trimmed);
    } catch {
      invalidLsn = true;
    }
  }

  const applyTimeTravel = () => {
    if (invalidLsn || (!trimmed && asOfLsn === undefined)) return;
    onChangeAsOfLsn(requestedLsn);
    setTtOpen(false);
  };

  return (
    <header className="studio-header">
      <div className="flex items-center gap-2 shrink-0">
        <img src="/ui/mark.svg" alt="" width="28" height="28" />
        <span className="studio-brand" title={t('appSubtitle')}>
          SimpleDB <span>Studio</span>
        </span>
      </div>
      <button
        type="button"
        onClick={onToggleSidebar}
        title={t('toggleSidebar')}
        aria-expanded={sidebarOpen}
        className="icon-tool"
      >
        <PanelLeft />
      </button>
      <div className="connection-path">
        <button
          type="button"
          onClick={onOpenConnectionModal}
          title={`${t('connectionSettings')} · ${profile.name}`}
          className="tool connection-name"
        >
          <Settings2 />
          <span className="truncate">{profile.name}</span>
        </button>
        <span className="path-slash">/</span>
        <button
          type="button"
          onClick={onOpenConnectionModal}
          title={`${t('tenant')}: ${profile.tenant}`}
          className="tool tenant"
        >
          <Layers />
          <span className="truncate">{profile.tenant}</span>
        </button>
        <span className="path-slash">/</span>
        <div className="database-picker">
          <Database size={15} className="shrink-0" />
          <select
            aria-label={t('database')}
            title={profile.database}
            value={profile.database}
            onChange={(e) => onSelectDatabase(e.target.value)}
            className="custom-select"
          >
            {dbOptions.map((db) => <option key={db} value={db}>{db}</option>)}
          </select>
          <ChevronDown size={14} className="pointer-events-none absolute right-2" />
        </div>
      </div>

      <div className="header-tools">
        {/* Time Travel Control */}
        <div className="relative flex items-center" ref={ttRef} data-popover>
          <button
            type="button"
            onClick={() => {
              if (!ttOpen) setTtInput(String(asOfLsn ?? ''));
              setTtOpen((o) => !o);
            }}
            className="tool time-travel"
            title={t('timeTravel')}
            aria-expanded={ttOpen}
            aria-pressed={asOfLsn !== undefined}
          >
            <Clock />
            <span className="truncate max-w-[155px]">
              {asOfLsn !== undefined ? `AS OF LSN ${asOfLsn}` : t('timeTravel')}
            </span>
          </button>
          {asOfLsn !== undefined && (
            <button
              type="button"
              onClick={() => { onChangeAsOfLsn(undefined); setTtOpen(false); }}
              className="hidden xl:block rounded hover:bg-[var(--bg-hover)] p-1"
              title={t('clearTimeTravel')}
            >
              <X size={14} />
            </button>
          )}

          {ttOpen && (
            <div
              className="time-popup absolute right-0 top-full mt-1.5 w-[300px] rounded-lg border p-3 shadow-xl z-50"
              style={{
                backgroundColor: 'var(--bg-elevated)',
                borderColor: 'var(--border-strong)',
              }}
            >
              <div className="text-[12px] font-semibold mb-1" style={{ color: 'var(--text-primary)' }}>
                {t('timeTravel')} (X-DB-As-Of-LSN)
              </div>
              <p className="text-[11px] mb-2.5" style={{ color: 'var(--text-muted)' }}>
                {t('timeTravelHint')}
              </p>
              <div className="flex gap-1.5 mb-2">
                <input
                  type="text"
                  inputMode="numeric"
                  autoFocus
                  aria-label={t('lsn')}
                  aria-invalid={invalidLsn}
                  aria-describedby={invalidLsn ? 'lsn-error' : undefined}
                  value={ttInput}
                  onChange={(e) => setTtInput(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter' && !e.nativeEvent.isComposing) applyTimeTravel();
                  }}
                  placeholder={health ? String(health.visible_lsn) : '0'}
                  className="flex-1 min-w-0 px-2.5 py-1.5 rounded border text-[12px] font-mono-code outline-none focus:border-[var(--focus)]"
                  style={{
                    backgroundColor: 'var(--bg-input)',
                    borderColor: 'var(--border-strong)',
                    color: 'var(--text-primary)',
                  }}
                />
                <button
                  type="button"
                  onClick={applyTimeTravel}
                  disabled={invalidLsn || (!trimmed && asOfLsn === undefined)}
                  className="primary disabled:opacity-50 px-3 py-1.5 rounded text-[12px] font-medium shrink-0 whitespace-nowrap"
                >
                  {t('apply')}
                </button>
              </div>
              {invalidLsn && (
                <p id="lsn-error" role="alert" className="mb-2 text-xs text-[var(--rose)]">{t('invalidLsn')}</p>
              )}
              <div className="flex flex-wrap items-center justify-between gap-1 text-[11px]">
                <button
                  type="button"
                  onClick={() => {
                    const cur = maxLsn(health?.visible_lsn ?? 0, minLsn);
                    setTtInput(String(cur));
                  }}
                  className="underline hover:opacity-80"
                  style={{ color: 'var(--accent-text)' }}
                >
                  {t('useCurrentLsn')} ({maxLsn(health?.visible_lsn ?? 0, minLsn)})
                </button>
                {asOfLsn !== undefined && (
                  <button
                    type="button"
                    onClick={() => {
                      onChangeAsOfLsn(undefined);
                      setTtOpen(false);
                    }}
                    className="hover:underline"
                    style={{ color: 'var(--rose)' }}
                  >
                    {t('clearTimeTravel')}
                  </button>
                )}
              </div>
              {recentLsns.length > 0 && (
                <div className="mt-2.5 pt-2 border-t" style={{ borderColor: 'var(--border-subtle)' }}>
                  <div className="text-[10px] font-semibold uppercase tracking-wider mb-1.5" style={{ color: 'var(--text-muted)' }}>
                    {t('recentLsns')}
                  </div>
                  <div className="flex flex-wrap gap-1">
                    {recentLsns.map((item) => (
                      <button
                        key={item.lsn}
                        type="button"
                        onClick={() => {
                          onChangeAsOfLsn(item.lsn);
                          setTtOpen(false);
                        }}
                        className="px-2 py-0.5 rounded border text-[10px] font-mono-code transition-colors hover:border-[var(--amber)]"
                        style={{
                          backgroundColor: asOfLsn === item.lsn ? 'var(--amber-soft)' : 'var(--bg-panel)',
                          borderColor: asOfLsn === item.lsn ? 'var(--amber)' : 'var(--border-subtle)',
                          color: asOfLsn === item.lsn ? 'var(--amber)' : 'var(--text-primary)',
                        }}
                      >
                        LSN {item.lsn} <span style={{ color: 'var(--text-muted)' }}>({item.time})</span>
                      </button>
                    ))}
                  </div>
                </div>
              )}
            </div>
          )}
        </div>
        <span className="header-divider" />
        {authMe?.authenticated && (
          <div
            className="hidden lg:flex items-center gap-1.5 px-2 py-1 rounded-md border text-[11px]"
            style={{
              backgroundColor: 'var(--emerald-soft)',
              borderColor: 'var(--border-subtle)',
              color: 'var(--emerald)',
            }}
            title={`${authMe.principal} (${authMe.rbac_roles.join(', ') || authMe.role})`}
          >
            <ShieldCheck className="w-3.5 h-3.5 shrink-0" />
            <span className="font-mono-code max-w-[88px] xl:max-w-[120px] truncate">{authMe.principal}</span>
            {authMe.rbac_roles.length > 0 && (
              <span className="text-[10px] opacity-85 max-w-[60px] truncate">({authMe.rbac_roles[0]})</span>
            )}
            {onLogoutSso && profile.apiKey && (
              <button
                type="button"
                onClick={onLogoutSso}
                title={t('oidcSignOut')}
                className="ml-0.5 p-0.5 rounded hover:bg-black/15"
              >
                <LogOut className="w-3 h-3" />
              </button>
            )}
          </div>
        )}
        <a
          href="/v1/docs"
          target="_blank"
          rel="noreferrer"
          title={t('apiDocs')}
          className="icon-tool"
        >
          <BookOpen className="w-4 h-4" />
        </a>

        <button
          type="button"
          onClick={toggleLang}
          title="Switch Language / 切换语言"
          className="tool language"
        >
          <Globe className="w-3.5 h-3.5" />
          <span>{t('langSwitch')}</span>
        </button>

        <button
          type="button"
          onClick={onToggleTheme}
          title={theme === 'dark' ? t('themeLight') : t('themeDark')}
          className="icon-tool"
        >
          {theme === 'dark' ? <Sun className="w-4 h-4" /> : <Moon className="w-4 h-4" />}
        </button>

        <button
          type="button"
          onClick={onOpenShortcuts}
          title={t('shortcuts')}
          className="icon-tool"
        >
          <Keyboard />
        </button>
      </div>
    </header>
  );
};
