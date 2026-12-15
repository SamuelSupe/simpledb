//! Primary-local SQL session locks.
use parking_lot::RwLock;
use simpledb_common::{DbError, DbResult, TenantId};
use simpledb_txn::LockMode;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;
use uuid::Uuid;

tokio::task_local! { pub static SESSION_ID: Uuid; pub static REPLACING: bool; }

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

macro_rules! tl_fns {
    ($s:ident; $($n:ident($($a:ident: $t:ty),*) => $b:expr;)*) => {
        $(pub fn $n(&$s $(, $a: $t)*) { $b })*
    };
}

impl TableLocks {
    pub fn check(&self, tid: TenantId, db: &str, table: &str, write: bool) -> DbResult<()> {
        if !self.active.load(Ordering::Acquire) {
            return Ok(());
        }
        let owner = SESSION_ID.try_with(|id| *id).ok();
        let (now, name) = (Instant::now(), table.to_ascii_lowercase());
        for (id, set) in self.held.read().iter() {
            if set.tenant != tid || set.expires <= now || !set.database.eq_ignore_ascii_case(db) {
                continue;
            }
            if let Some(&mode) = set.tables.get(&name) {
                if owner == Some(*id) {
                    if write
                        && mode == LockMode::Shared
                        && !REPLACING.try_with(|v| *v).unwrap_or(false)
                    {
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
    pub fn install(
        &self,
        owner: Uuid,
        tenant: TenantId,
        db: &str,
        tables: BTreeMap<String, LockMode>,
        expires: Instant,
    ) -> DbResult<()> {
        let (mut held, now) = (self.held.write(), Instant::now());
        held.retain(|_, s| s.expires > now);
        let clash = held.iter().any(|(id, s)| {
            *id != owner
                && s.tenant == tenant
                && s.database.eq_ignore_ascii_case(db)
                && tables.iter().any(|(t, &m)| {
                    s.tables.iter().any(|(ht, &hm)| {
                        ht.eq_ignore_ascii_case(t)
                            && (m == LockMode::Exclusive || hm == LockMode::Exclusive)
                    })
                })
        });
        if clash {
            return Err(DbError::LockWaitTimeout);
        }
        if tables.is_empty() {
            held.remove(&owner);
        } else {
            let tables = tables
                .into_iter()
                .map(|(k, v)| (k.to_ascii_lowercase(), v))
                .collect();
            held.insert(
                owner,
                Held {
                    tenant,
                    database: db.into(),
                    tables,
                    expires,
                },
            );
        }
        self.active.store(!held.is_empty(), Ordering::Release);
        Ok(())
    }
    tl_fns! { self;
        refresh(id: Uuid, expires: Instant) => if self.active.load(Ordering::Acquire) && let Some(set) = self.held.write().get_mut(&id) { set.expires = expires; };
        release(id: Uuid) => if self.active.load(Ordering::Acquire) { let mut held = self.held.write(); held.remove(&id); self.active.store(!held.is_empty(), Ordering::Release); };
    }
}
