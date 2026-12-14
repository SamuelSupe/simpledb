//! Primary-local SQL session locks. Transaction schema locks fence writers while
//! a new set is installed. MVCC readers check the set before accessing a table.
use parking_lot::RwLock;
use simpledb_common::{DbError, DbResult, TenantId};
use simpledb_txn::LockMode;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;
use uuid::Uuid;

tokio::task_local! { pub static SESSION_ID: Uuid; }

struct Held {
    tenant: TenantId,
    database: String,
    tables: BTreeMap<String, LockMode>,
    expires: Instant,
}

#[derive(Default)]
pub struct TableLocks {
    active: AtomicBool,
    held: RwLock<HashMap<Uuid, Held>>,
}

impl TableLocks {
    pub fn check(&self, tid: TenantId, db: &str, table: &str, write: bool) -> DbResult<()> {
        if !self.active.load(Ordering::Acquire) {
            return Ok(());
        }
        let owner = SESSION_ID.try_with(|id| *id).ok();
        let now = Instant::now();
        let name = table.to_ascii_lowercase();
        for (id, set) in self.held.read().iter() {
            if set.tenant != tid || set.expires <= now || !set.database.eq_ignore_ascii_case(db) {
                continue;
            }
            if let Some(&mode) = set.tables.get(&name) {
                if owner == Some(*id) {
                    if write && mode == LockMode::Shared {
                        return Err(DbError::SemanticError(format!(
                            "table '{table}' locked for READ"
                        )));
                    }
                } else if write || mode == LockMode::Exclusive {
                    return Err(DbError::LockWaitTimeout);
                }
            }
        }
        Ok(())
    }

    /// The caller holds exclusive transaction schema locks on every target.
    pub fn install(
        &self,
        owner: Uuid,
        tenant: TenantId,
        db: &str,
        tables: BTreeMap<String, LockMode>,
        expires: Instant,
    ) {
        let mut held = self.held.write();
        held.insert(
            owner,
            Held {
                tenant,
                database: db.into(),
                tables,
                expires,
            },
        );
        self.active.store(true, Ordering::Release);
    }

    pub fn refresh(&self, id: Uuid, expires: Instant) {
        if self.active.load(Ordering::Acquire)
            && let Some(set) = self.held.write().get_mut(&id)
        {
            set.expires = expires;
        }
    }

    pub fn release(&self, id: Uuid) {
        if self.active.load(Ordering::Acquire) {
            let mut held = self.held.write();
            held.remove(&id);
            self.active.store(!held.is_empty(), Ordering::Release);
        }
    }
}
