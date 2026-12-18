import type { Lsn } from '../api/types';
import { useCallback, useEffect, useState } from 'react';
import { beginTx, commitTx, executeQuery, rollbackTx } from '../api/client';
import type { ActiveTransactionState, ConnectionProfile, IsolationLevel } from '../api/types';

export function useTransaction(
  profile: ConnectionProfile,
  sessionId: string,
  onCommitLsn: (lsn: Lsn) => void,
  onSchemaDirty: () => void,
  onTxIdChange?: (txId: string | undefined) => void,
) {
  const [tx, setTx] = useState<ActiveTransactionState | null>(null);
  const [isolation, setIsolation] = useState<IsolationLevel>('repeatable_read');
  const [readOnly, setReadOnly] = useState(false);
  const [busy, setBusy] = useState(false);
  const [remainingSecs, setRemainingSecs] = useState<number>(0);

  const [owner, setOwner] = useState(sessionId);
  if (owner !== sessionId) {
    setOwner(sessionId);
    setTx(null);
    setBusy(false);
  }

  // Live TTL countdown while tx is active
  useEffect(() => {
    if (!tx) {
      setRemainingSecs(0);
      return;
    }
    const tick = () => {
      const elapsed = Math.floor((Date.now() - tx.lastActivityAt) / 1000);
      const rem = Math.max(0, tx.expiresInSecs - elapsed);
      setRemainingSecs(rem);
    };
    tick();
    const timer = window.setInterval(tick, 1000);
    return () => window.clearInterval(timer);
  }, [tx]);

  const touchActivity = useCallback(() => {
    setTx((prev) => (prev ? { ...prev, lastActivityAt: Date.now() } : null));
  }, []);

  const begin = useCallback(
    async (opts?: { isolation?: IsolationLevel; readOnly?: boolean }) => {
      setBusy(true);
      try {
        const iso = opts?.isolation ?? isolation;
        const ro = opts?.readOnly ?? readOnly;
        const { data } = await beginTx(profile, { isolation: iso, read_only: ro });
        const next: ActiveTransactionState = {
          txId: data.tx_id,
          readLsn: data.read_lsn,
          isolation: iso,
          readOnly: ro,
          expiresInSecs: data.expires_in_secs,
          lastActivityAt: Date.now(),
          savepoints: [],
        };
        setTx(next);
        onTxIdChange?.(next.txId);
        return next;
      } finally {
        setBusy(false);
      }
    },
    [isolation, readOnly, profile, onTxIdChange],
  );

  const commit = useCallback(async () => {
    if (!tx) return null;
    setBusy(true);
    try {
      const { data } = await commitTx(profile, tx.txId, profile.durability);
      onTxIdChange?.(undefined);
      setTx(null);
      onCommitLsn(data.commit_lsn);
      return data;
    } finally {
      setBusy(false);
    }
  }, [tx, profile, onCommitLsn, onTxIdChange]);

  const rollback = useCallback(async () => {
    if (!tx) return null;
    setBusy(true);
    try {
      const { data } = await rollbackTx(profile, tx.txId);
      onTxIdChange?.(undefined);
      setTx(null);
      return data;
    } finally {
      setBusy(false);
    }
  }, [tx, profile, onTxIdChange]);

  const createSavepoint = useCallback(
    async (rawName: string) => {
      if (!tx) return;
      const name = rawName.trim().replace(/[^A-Za-z0-9_]/g, '');
      if (!name) return;
      setBusy(true);
      try {
        await executeQuery(profile, { sql: `SAVEPOINT ${name}` }, { txId: tx.txId });
        setTx((prev) =>
          prev
            ? {
                ...prev,
                lastActivityAt: Date.now(),
                savepoints: [...prev.savepoints.filter((s) => s !== name), name],
              }
            : null,
        );
      } finally {
        setBusy(false);
      }
    },
    [tx, profile],
  );

  const rollbackToSavepoint = useCallback(
    async (name: string) => {
      if (!tx) return;
      setBusy(true);
      try {
        await executeQuery(profile, { sql: `ROLLBACK TO SAVEPOINT ${name}` }, { txId: tx.txId });
        setTx((prev) => {
          if (!prev) return null;
          const idx = prev.savepoints.indexOf(name);
          return {
            ...prev,
            lastActivityAt: Date.now(),
            savepoints: idx >= 0 ? prev.savepoints.slice(0, idx + 1) : prev.savepoints,
          };
        });
        onSchemaDirty();
      } finally {
        setBusy(false);
      }
    },
    [tx, profile, onSchemaDirty],
  );

  const releaseSavepoint = useCallback(
    async (name: string) => {
      if (!tx) return;
      setBusy(true);
      try {
        await executeQuery(profile, { sql: `RELEASE SAVEPOINT ${name}` }, { txId: tx.txId });
        setTx((prev) => {
          if (!prev) return null;
          const idx = prev.savepoints.indexOf(name);
          return {
            ...prev,
            lastActivityAt: Date.now(),
            savepoints: idx >= 0 ? prev.savepoints.slice(0, idx) : prev.savepoints,
          };
        });
      } finally {
        setBusy(false);
      }
    },
    [tx, profile],
  );

  const recordManualSavepoint = useCallback((kind: 'add' | 'rollback_to' | 'release', name: string) => {
    setTx((prev) => {
      if (!prev) return null;
      if (kind === 'add') {
        return {
          ...prev,
          lastActivityAt: Date.now(),
          savepoints: [...prev.savepoints.filter((s) => s !== name), name],
        };
      }
      const idx = prev.savepoints.findIndex((s) => s.toLowerCase() === name.toLowerCase());
      if (kind === 'rollback_to') {
        return {
          ...prev,
          lastActivityAt: Date.now(),
          savepoints: idx >= 0 ? prev.savepoints.slice(0, idx + 1) : prev.savepoints,
        };
      }
      return {
        ...prev,
        lastActivityAt: Date.now(),
        savepoints: idx >= 0 ? prev.savepoints.slice(0, idx) : prev.savepoints,
      };
    });
  }, []);

  const clearExpiredTx = useCallback(() => {
    onTxIdChange?.(undefined);
    setTx(null);
  }, [onTxIdChange]);

  return {
    tx,
    isolation,
    setIsolation,
    readOnly,
    setReadOnly,
    busy,
    remainingSecs,
    touchActivity,
    begin,
    commit,
    rollback,
    createSavepoint,
    rollbackToSavepoint,
    releaseSavepoint,
    recordManualSavepoint,
    clearExpiredTx,
  };
}
