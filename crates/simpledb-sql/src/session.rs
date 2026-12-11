use simpledb_common::{Datum, DbError, DbResult, TenantContext, TenantId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uuid::Uuid;

const IDLE_TIMEOUT: Duration = Duration::from_secs(3600);
const DEFAULT_MODE: &str = "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION";

struct Session {
    tenant: TenantId,
    principal: String,
    last_seen: Instant,
    locks: HashMap<String, u32>,
    sql_mode: String,
}

#[derive(Default)]
pub struct Sessions(Mutex<HashMap<Uuid, Session>>);

impl Sessions {
    pub fn open(&self, tenant: &TenantContext) -> DbResult<Uuid> {
        let mut sessions = self.0.lock().unwrap();
        sessions.retain(|_, s| s.last_seen.elapsed() < IDLE_TIMEOUT);
        if sessions
            .values()
            .filter(|s| s.tenant == tenant.tenant_id)
            .count()
            >= tenant.quota.max_active_txns as usize
        {
            return Err(DbError::QueryLimitExceeded(
                "tenant SQL session limit reached".into(),
            ));
        }
        let id = Uuid::new_v4();
        sessions.insert(
            id,
            Session {
                tenant: tenant.tenant_id,
                principal: tenant.principal.clone(),
                last_seen: Instant::now(),
                locks: HashMap::new(),
                sql_mode: DEFAULT_MODE.into(),
            },
        );
        Ok(id)
    }

    pub(crate) fn touch(&self, tenant: &TenantContext, id: Uuid) -> DbResult<()> {
        let mut sessions = self.0.lock().unwrap();
        let session = sessions
            .get_mut(&id)
            .filter(|s| {
                s.tenant == tenant.tenant_id
                    && s.principal == tenant.principal
                    && s.last_seen.elapsed() < IDLE_TIMEOUT
            })
            .ok_or_else(invalid)?;
        session.last_seen = Instant::now();
        Ok(())
    }

    pub fn close(&self, tenant: &TenantContext, id: Uuid) -> DbResult<()> {
        let mut sessions = self.0.lock().unwrap();
        if let Some(session) = sessions.get(&id)
            && (session.tenant != tenant.tenant_id || session.principal != tenant.principal)
        {
            return Err(invalid());
        }
        sessions.remove(&id);
        Ok(())
    }
}

fn invalid() -> DbError {
    DbError::SemanticError("invalid or expired SQL session".into())
}

tokio::task_local! { pub(crate) static ACTIVE: (Arc<Sessions>, Uuid); }

fn with_session<T>(
    f: impl FnOnce(&mut HashMap<Uuid, Session>, Uuid) -> DbResult<T>,
) -> DbResult<T> {
    ACTIVE
        .try_with(|(registry, id)| {
            let mut sessions = registry.0.lock().unwrap();
            if !sessions.contains_key(id) {
                return Err(invalid());
            }
            f(&mut sessions, *id)
        })
        .map_err(|_| DbError::SemanticError("this operation requires X-DB-Session-ID".into()))?
}

pub(crate) fn sql_mode() -> String {
    with_session(|sessions, id| Ok(sessions[&id].sql_mode.clone()))
        .unwrap_or_else(|_| DEFAULT_MODE.into())
}

pub(crate) fn set_mode(value: &str) -> DbResult<()> {
    let mode = value.to_ascii_uppercase();
    if mode.split(',').any(|s| {
        !matches!(
            s.trim(),
            "" | "STRICT_TRANS_TABLES" | "STRICT_ALL_TABLES" | "NO_ENGINE_SUBSTITUTION"
        )
    }) {
        return Err(DbError::Unsupported(format!(
            "unsupported SQL mode {value}"
        )));
    }
    with_session(|sessions, id| {
        sessions.get_mut(&id).unwrap().sql_mode = mode;
        Ok(())
    })
}

pub(crate) fn named_lock(acquire: bool, args: &[Datum]) -> DbResult<Datum> {
    if args.len() != if acquire { 2 } else { 1 } {
        return Err(DbError::SemanticError(
            "invalid named lock arguments".into(),
        ));
    }
    if args.iter().any(Datum::is_null) {
        return Ok(Datum::Null);
    }
    if acquire && args[1].as_i64() != Some(0) {
        return Err(DbError::Unsupported(
            "GET_LOCK supports a zero timeout".into(),
        ));
    }
    let name = args[0]
        .as_str()
        .filter(|s| !s.is_empty() && s.chars().count() <= 64)
        .ok_or_else(|| DbError::SemanticError("lock name must contain 1 to 64 characters".into()))?
        .to_lowercase();
    with_session(|sessions, id| {
        let tenant = sessions[&id].tenant;
        let owner = sessions
            .iter()
            .find(|(_, s)| {
                s.tenant == tenant
                    && s.last_seen.elapsed() < IDLE_TIMEOUT
                    && s.locks.contains_key(&name)
            })
            .map(|(id, _)| *id);
        if owner.is_some_and(|owner| owner != id) {
            return Ok(Datum::Int64(0));
        }
        let locks = &mut sessions.get_mut(&id).unwrap().locks;
        if acquire {
            let count = locks.entry(name).or_default();
            *count = count
                .checked_add(1)
                .ok_or_else(|| DbError::DataOutOfRange("lock count overflow".into()))?;
        } else if let Some(count) = locks.get_mut(&name) {
            *count -= 1;
            if *count == 0 {
                locks.remove(&name);
            }
        } else {
            return Ok(Datum::Null);
        }
        Ok(Datum::Int64(1))
    })
}
