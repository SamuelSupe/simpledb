import { maxLsn, parseLsn } from '../api/session';
import type { Lsn } from '../api/types';
import React, { useEffect, useRef, useState } from 'react';
import {
  BookOpen,
  ChevronDown,
  Clock,
  Database,
  Globe,
  HelpCircle,
  Layers,
  LogOut,
  Moon,
  PanelLeft,
  Settings,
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
  healthStatus: 'connecting' | 'connected' | 'disconnected';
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
  onRefreshHealth: () => void;
}

export const TopBar: React.FC<TopBarProps> = ({
  profile,
  health,
  healthStatus,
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
  onRefreshHealth,
}) => {
  const { t, toggleLang } = useI18n();
  const [ttOpen, setTtOpen] = useState(false);
  const [ttInput, setTtInput] = useState(asOfLsn !== undefined ? String(asOfLsn) : '');
  const ttRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    setTtInput(asOfLsn !== undefined ? String(asOfLsn) : '');
  }, [asOfLsn]);

  useEffect(() => {
    if (!ttOpen) return;
    const onDocClick = (e: MouseEvent) => {
      if (ttRef.current && !ttRef.current.contains(e.target as Node)) {
        setTtOpen(false);
      }
    };
    document.addEventListener('mousedown', onDocClick);
    return () => document.removeEventListener('mousedown', onDocClick);
  }, [ttOpen]);

  const statusColor =
    healthStatus === 'connected'
      ? health?.status === 'fenced'
        ? 'var(--amber)'
        : 'var(--emerald)'
      : healthStatus === 'connecting'
        ? 'var(--amber)'
        : 'var(--rose)';

  const roleBadge = health?.role?.toUpperCase() ?? '...';
  const dbOptions = databases.includes(profile.database)
    ? databases
    : [profile.database, ...databases];

  const applyTimeTravel = () => {
    const trimmed = ttInput.trim();
    if (!trimmed) {
      onChangeAsOfLsn(undefined);
      setTtOpen(false);
      return;
    }
    if (/^\d{1,20}$/.test(trimmed) && BigInt(trimmed) <= 18446744073709551615n) {
      onChangeAsOfLsn(parseLsn(trimmed));
      setTtOpen(false);
    }
  };

  return (
    <header
      className="h-11 shrink-0 flex items-center justify-between px-3 gap-2 select-none border-b"
      style={{
        backgroundColor: 'var(--bg-surface)',
        borderColor: 'var(--border-subtle)',
      }}
    >
      {/* Left: Sidebar Toggle + Brand + Connection Pill */}
      <div className="flex items-center gap-2 min-w-0">
        <button
          type="button"
          onClick={onToggleSidebar}
          title="Toggle Sidebar"
          className="p-1.5 rounded-md transition-colors hover:bg-[var(--bg-hover)]"
          style={{ color: sidebarOpen ? 'var(--accent)' : 'var(--text-secondary)' }}
        >
          <PanelLeft className="w-4 h-4" />
        </button>

        <div className="flex items-center gap-2 pr-1">
          <div
            className="w-6 h-6 rounded-md flex items-center justify-center shrink-0"
            style={{
              background: 'linear-gradient(135deg, #0ea5e9 0%, #6366f1 100%)',
              color: '#fff',
            }}
          >
            <Database className="w-3.5 h-3.5" />
          </div>
          <div className="flex items-baseline gap-1.5">
            <span className="font-semibold text-[13px] tracking-tight" style={{ color: 'var(--text-primary)' }}>
              {t('appName')}
            </span>
            <span className="hidden xl:inline text-[11px]" style={{ color: 'var(--text-muted)' }}>
              {t('appSubtitle')}
            </span>
          </div>
        </div>

        <div className="h-4 w-[1px] mx-0.5" style={{ backgroundColor: 'var(--border-subtle)' }} />

        {/* Live Node Health Pill */}
        <button
          type="button"
          onClick={onRefreshHealth}
          title={`${profile.baseUrl || window.location.origin} — ${t('refresh')}`}
          className="flex items-center gap-1.5 px-2 py-1 rounded-md border text-[11px] transition-colors hover:bg-[var(--bg-hover)]"
          style={{
            backgroundColor: 'var(--bg-panel)',
            borderColor: 'var(--border-subtle)',
            color: 'var(--text-secondary)',
          }}
        >
          <span
            className="w-2 h-2 rounded-full shrink-0"
            style={{ backgroundColor: statusColor }}
          />
          <span className="font-semibold tracking-wide" style={{ color: 'var(--text-primary)' }}>
            {roleBadge}
          </span>
          {health && (
            <>
              <span style={{ color: 'var(--border-strong)' }}>·</span>
              <span className="font-mono-code">
                LSN {health.visible_lsn}
              </span>
              {health.role === 'router' && health.total_replicas !== undefined && (
                <>
                  <span className="hidden md:inline" style={{ color: 'var(--border-strong)' }}>·</span>
                  <span className="hidden md:inline font-mono-code">
                    {health.healthy_replicas}/{health.total_replicas}R
                  </span>
                </>
              )}
            </>
          )}
          {!health && (
            <span>
              {healthStatus === 'connecting' ? t('connecting') : t('disconnected')}
            </span>
          )}
        </button>

        {/* Tenant & Database Selector */}
        <div
          className="flex items-center rounded-md border overflow-hidden text-[12px]"
          style={{
            backgroundColor: 'var(--bg-panel)',
            borderColor: 'var(--border-subtle)',
          }}
        >
          <button
            type="button"
            onClick={onOpenConnectionModal}
            title={`${t('tenant')}: ${profile.tenant}`}
            className="flex items-center gap-1 px-2 py-1 border-r hover:bg-[var(--bg-hover)] transition-colors"
            style={{ borderColor: 'var(--border-subtle)', color: 'var(--text-secondary)' }}
          >
            <Layers className="w-3.5 h-3.5" style={{ color: 'var(--text-muted)' }} />
            <span className="font-mono-code text-[11px] max-w-[90px] truncate">{profile.tenant}</span>
          </button>
          <div className="relative flex items-center gap-1 pl-1.5">
            <Database className="w-3 h-3 shrink-0" style={{ color: 'var(--accent)' }} />
            <select
              aria-label={t('database')}
              value={profile.database}
              onChange={(e) => onSelectDatabase(e.target.value)}
              className="custom-select appearance-none bg-transparent text-[12px] font-mono-code font-medium py-1 pr-5 whitespace-nowrap outline-none cursor-pointer"
              style={{ color: 'var(--text-primary)' }}
            >
              {dbOptions.map((db) => (
                <option
                  key={db}
                  value={db}
                  style={{ backgroundColor: 'var(--bg-elevated)', color: 'var(--text-primary)' }}
                >
                  {db}
                </option>
              ))}
            </select>
            <ChevronDown
              className="w-3 h-3 pointer-events-none absolute right-1.5"
              style={{ color: 'var(--text-muted)' }}
            />
          </div>
        </div>

        {/* Time Travel Control */}
        <div className="relative" ref={ttRef}>
          <button
            type="button"
            onClick={() => setTtOpen((o) => !o)}
            className="flex items-center gap-1.5 px-2.5 py-1 rounded-md border text-[11px] font-medium transition-colors"
            style={
              asOfLsn !== undefined
                ? {
                    backgroundColor: 'var(--amber-soft)',
                    borderColor: 'var(--amber)',
                    color: 'var(--amber)',
                  }
                : {
                    backgroundColor: 'var(--bg-panel)',
                    borderColor: 'var(--border-subtle)',
                    color: 'var(--text-secondary)',
                  }
            }
          >
            <Clock className="w-3.5 h-3.5" />
            <span className="hidden sm:inline">
              {asOfLsn !== undefined ? `AS OF LSN ${asOfLsn}` : t('timeTravel')}
            </span>
            {asOfLsn !== undefined && (
              <span
                role="button"
                tabIndex={0}
                onClick={(e) => {
                  e.stopPropagation();
                  onChangeAsOfLsn(undefined);
                }}
                onKeyDown={(e) => {
                  if (e.key === 'Enter') {
                    e.stopPropagation();
                    onChangeAsOfLsn(undefined);
                  }
                }}
                className="ml-0.5 rounded hover:bg-black/15 p-0.5"
                title={t('clearTimeTravel')}
              >
                <X className="w-3 h-3" />
              </span>
            )}
          </button>

          {ttOpen && (
            <div
              className="absolute left-0 top-full mt-1.5 w-72 rounded-lg border p-3 shadow-xl z-50"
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
                  type="number"
                  min={0}
                  value={ttInput}
                  onChange={(e) => setTtInput(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter') applyTimeTravel();
                  }}
                  placeholder={health ? String(health.visible_lsn) : '0'}
                  className="flex-1 min-w-0 px-2.5 py-1.5 rounded border text-[12px] font-mono-code outline-none focus:border-[var(--accent)]"
                  style={{
                    backgroundColor: 'var(--bg-input)',
                    borderColor: 'var(--border-strong)',
                    color: 'var(--text-primary)',
                  }}
                />
                <button
                  type="button"
                  onClick={applyTimeTravel}
                  className="px-3 py-1.5 rounded text-[12px] font-medium text-white shrink-0 whitespace-nowrap"
                  style={{ backgroundColor: 'var(--accent)' }}
                >
                  {t('apply')}
                </button>
              </div>
              <div className="flex items-center justify-between text-[11px]">
                <button
                  type="button"
                  onClick={() => {
                    const cur = maxLsn(health?.visible_lsn ?? 0, minLsn);
                    setTtInput(String(cur));
                  }}
                  className="underline hover:opacity-80"
                  style={{ color: 'var(--accent)' }}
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
      </div>

      {/* Right: Principal Badge, Connection Settings, Docs, Lang, Theme, Shortcuts */}
      <div className="flex items-center gap-1 shrink-0">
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
            <span className="font-mono-code max-w-[120px] truncate">{authMe.principal}</span>
            {authMe.rbac_roles.length > 0 && (
              <span className="text-[10px] opacity-85">({authMe.rbac_roles[0]})</span>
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
        <button
          type="button"
          onClick={onOpenConnectionModal}
          className="flex items-center gap-1.5 px-2.5 py-1 rounded-md border text-[12px] transition-colors hover:bg-[var(--bg-hover)]"
          style={{
            backgroundColor: 'var(--bg-panel)',
            borderColor: 'var(--border-subtle)',
            color: 'var(--text-primary)',
          }}
        >
          <Settings className="w-3.5 h-3.5" style={{ color: 'var(--text-secondary)' }} />
          <span className="hidden md:inline max-w-[140px] truncate">{profile.name}</span>
        </button>

        <a
          href="/v1/docs"
          target="_blank"
          rel="noreferrer"
          title={t('apiDocs')}
          className="p-1.5 rounded-md transition-colors hover:bg-[var(--bg-hover)]"
          style={{ color: 'var(--text-secondary)' }}
        >
          <BookOpen className="w-4 h-4" />
        </a>

        <button
          type="button"
          onClick={toggleLang}
          title="Switch Language / 切换语言"
          className="flex items-center gap-1 px-2 py-1 rounded-md text-[11px] font-semibold transition-colors hover:bg-[var(--bg-hover)]"
          style={{ color: 'var(--text-secondary)' }}
        >
          <Globe className="w-3.5 h-3.5" />
          <span>{t('langSwitch')}</span>
        </button>

        <button
          type="button"
          onClick={onToggleTheme}
          title={theme === 'dark' ? t('themeLight') : t('themeDark')}
          className="p-1.5 rounded-md transition-colors hover:bg-[var(--bg-hover)]"
          style={{ color: 'var(--text-secondary)' }}
        >
          {theme === 'dark' ? <Sun className="w-4 h-4" /> : <Moon className="w-4 h-4" />}
        </button>

        <button
          type="button"
          onClick={onOpenShortcuts}
          title={t('shortcuts')}
          className="p-1.5 rounded-md transition-colors hover:bg-[var(--bg-hover)]"
          style={{ color: 'var(--text-secondary)' }}
        >
          <HelpCircle className="w-4 h-4" />
        </button>
      </div>
    </header>
  );
};
