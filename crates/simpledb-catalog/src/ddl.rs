//! The catalog version is the commit record. While the job exists, only its
//! owner or a later exclusive lease may repair Cells and unblock traffic.
use crate::GlobalTableMeta;
use serde::{Deserialize, Serialize};
use simpledb_common::{DbError, DbResult};

pub const OWNER_TTL_SECS: u64 = 12;

macro_rules! ddl_dto {
    ($($n:ident { $($f:ident: $t:ty),* };)*) => {
        $(
            #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
            pub struct $n { $(pub $f: $t,)* }
        )*
    };
}
ddl_dto! {
    DdlEntry { tenant: String, db: String, name: String, table_id: u32, before: u32, after: u32 };
    DdlJob { id: u64, version: u64, cells: Vec<String>, entries: Vec<DdlEntry> };
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum DdlAction {
    Prepare,
    Renew,
    Publish(Vec<GlobalTableMeta>, u64),
    Finish,
    OpenCopy,
    CloseCopy,
}

impl DdlJob {
    pub fn covers(&self, meta: &GlobalTableMeta) -> bool {
        self.entries.iter().any(|e| {
            e.table_id == meta.schema.table_id && e.tenant.eq_ignore_ascii_case(&meta.tenant_slug)
        })
    }

    pub fn published(&self, version: u64) -> DbResult<bool> {
        match version {
            v if v == self.version => Ok(false),
            v if v == self.version + 1 => Ok(true),
            _ => Err(DbError::Corruption(
                "unexpected catalog version for pending DDL".into(),
            )),
        }
    }
    pub fn validate(&self, tables: &[GlobalTableMeta]) -> DbResult<()> {
        let key = |t: &str, d: &str, n: &str| {
            (
                t.to_ascii_lowercase(),
                d.to_ascii_lowercase(),
                n.to_ascii_lowercase(),
            )
        };
        let mut expected = std::collections::HashMap::with_capacity(tables.len());
        for e in self.entries.iter().filter(|e| e.after != 0) {
            let target = key(&e.tenant, &e.db, &e.name);
            if expected.insert(target, (e.table_id, e.after)).is_some() {
                return Err(DbError::Corruption("duplicate DDL target".into()));
            }
        }
        if self.entries.is_empty() || tables.len() != expected.len() {
            return Err(DbError::Corruption("DDL target mismatch".into()));
        }
        for m in tables {
            let target = key(&m.tenant_slug, &m.db_name, &m.schema.name);
            if expected.remove(&target) != Some((m.schema.table_id, m.physical_id())) {
                return Err(DbError::Corruption("DDL target mismatch".into()));
            }
        }
        Ok(())
    }
}
