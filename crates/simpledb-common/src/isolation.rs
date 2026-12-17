//! Shared transaction isolation policy used across standalone and distributed paths.
use crate::IsolationLevel;

/// Class of read performed by a SQL statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadKind {
    /// Plain non-locking `SELECT`.
    Snapshot,
    /// Explicit locking read (`SELECT ... FOR UPDATE` / `FOR SHARE`).
    Locking,
    /// Data-modifying scan/lookup (`UPDATE` / `DELETE` / `INSERT` conflict check).
    Dml,
}

/// Which version boundary a read should observe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadVersion {
    /// Fixed transaction start snapshot (`start_ts` / `read_ts`).
    TransactionSnapshot,
    /// Statement-level snapshot allocated at statement entry.
    StatementSnapshot,
    /// Latest committed version (current read), re-verified after locking.
    Current,
}

/// Rule determining the per-key write-conflict baseline on first write to a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictRule {
    /// RC: conflict baseline is the version observed by the writing statement.
    FirstWrite,
    /// RR: conflict baseline is the key's explicitly locked & verified version, else `start_ts`.
    TransactionOrLockedKey,
    /// StrictSnapshot: conflict baseline is always `start_ts`.
    TransactionSnapshot,
}

/// Policy interface shared by standalone MVCC, distributed interactive tx, and distributed batch tx.
pub trait IsolationRules {
    fn read_version(&self, kind: ReadKind) -> ReadVersion;
    fn conflict_rule(&self) -> ConflictRule;
    fn allow_lock_refresh(&self) -> bool;
}

/// Concrete isolation policy backed by [`IsolationLevel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IsolationPolicy {
    pub level: IsolationLevel,
}

impl IsolationPolicy {
    #[inline]
    pub const fn new(level: IsolationLevel) -> Self { Self { level } }

    /// Compute the per-key conflict baseline for the first write intent on a key.
    ///
    /// Callers MUST preserve any existing baseline once a write intent for that key
    /// has already been staged in the current transaction (subsequent locks cannot
    /// retroactively relax an already-formed write intent).
    #[inline]
    pub fn first_write_conflict_ts(self, start_ts: u64, stmt_ts: u64, explicit_locked_ts: Option<u64>) -> u64 {
        match self.conflict_rule() {
            ConflictRule::FirstWrite => explicit_locked_ts.map_or(stmt_ts, |l| l.max(stmt_ts)),
            ConflictRule::TransactionOrLockedKey => explicit_locked_ts.unwrap_or(start_ts).max(start_ts),
            ConflictRule::TransactionSnapshot => start_ts,
        }
    }

    /// Whether multi-statement fused single-timestamp execution is safe for this isolation level.
    #[inline]
    pub const fn allows_single_ts_fusion(self) -> bool {
        match self.level {
            // RC requires per-statement fresh snapshots across statements.
            IsolationLevel::ReadCommitted => false,
            // RR and StrictSnapshot preserve transaction start_ts conflict checks when no explicit
            // FOR UPDATE locks exist (batch transactions never contain SELECT FOR UPDATE).
            IsolationLevel::RepeatableRead | IsolationLevel::StrictSnapshot => true,
        }
    }
}

impl From<IsolationLevel> for IsolationPolicy {
    #[inline]
    fn from(level: IsolationLevel) -> Self { Self::new(level) }
}

impl IsolationRules for IsolationPolicy {
    #[inline]
    fn read_version(&self, kind: ReadKind) -> ReadVersion {
        match (self.level, kind) {
            (IsolationLevel::ReadCommitted, ReadKind::Snapshot) => ReadVersion::StatementSnapshot,
            (IsolationLevel::ReadCommitted, ReadKind::Locking | ReadKind::Dml) => ReadVersion::Current,
            (IsolationLevel::RepeatableRead, ReadKind::Snapshot) => ReadVersion::TransactionSnapshot,
            (IsolationLevel::RepeatableRead, ReadKind::Locking | ReadKind::Dml) => ReadVersion::Current,
            (IsolationLevel::StrictSnapshot, _) => ReadVersion::TransactionSnapshot,
        }
    }

    #[inline]
    fn conflict_rule(&self) -> ConflictRule {
        match self.level {
            IsolationLevel::ReadCommitted => ConflictRule::FirstWrite,
            IsolationLevel::RepeatableRead => ConflictRule::TransactionOrLockedKey,
            IsolationLevel::StrictSnapshot => ConflictRule::TransactionSnapshot,
        }
    }

    #[inline]
    fn allow_lock_refresh(&self) -> bool {
        !matches!(self.level, IsolationLevel::StrictSnapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolation_policy_matrix_matches_unified_contract() {
        let rc = IsolationPolicy::new(IsolationLevel::ReadCommitted);
        let rr = IsolationPolicy::new(IsolationLevel::RepeatableRead);
        let ss = IsolationPolicy::new(IsolationLevel::StrictSnapshot);

        assert_eq!(rc.read_version(ReadKind::Snapshot), ReadVersion::StatementSnapshot);
        assert_eq!(rc.read_version(ReadKind::Locking), ReadVersion::Current);
        assert_eq!(rc.read_version(ReadKind::Dml), ReadVersion::Current);
        assert_eq!(rc.conflict_rule(), ConflictRule::FirstWrite);
        assert!(rc.allow_lock_refresh());
        assert!(!rc.allows_single_ts_fusion());
        assert_eq!(rc.first_write_conflict_ts(100, 120, None), 120);
        assert_eq!(rc.first_write_conflict_ts(100, 120, Some(150)), 150);

        assert_eq!(rr.read_version(ReadKind::Snapshot), ReadVersion::TransactionSnapshot);
        assert_eq!(rr.read_version(ReadKind::Locking), ReadVersion::Current);
        assert_eq!(rr.read_version(ReadKind::Dml), ReadVersion::Current);
        assert_eq!(rr.conflict_rule(), ConflictRule::TransactionOrLockedKey);
        assert!(rr.allow_lock_refresh());
        assert!(rr.allows_single_ts_fusion());
        assert_eq!(rr.first_write_conflict_ts(100, 120, None), 100);
        assert_eq!(rr.first_write_conflict_ts(100, 120, Some(150)), 150);

        assert_eq!(ss.read_version(ReadKind::Snapshot), ReadVersion::TransactionSnapshot);
        assert_eq!(ss.read_version(ReadKind::Locking), ReadVersion::TransactionSnapshot);
        assert_eq!(ss.read_version(ReadKind::Dml), ReadVersion::TransactionSnapshot);
        assert_eq!(ss.conflict_rule(), ConflictRule::TransactionSnapshot);
        assert!(!ss.allow_lock_refresh());
        assert!(ss.allows_single_ts_fusion());
        assert_eq!(ss.first_write_conflict_ts(100, 120, None), 100);
        assert_eq!(ss.first_write_conflict_ts(100, 120, Some(150)), 100);
    }
}
