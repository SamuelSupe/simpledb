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
}

impl DdlJob {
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
        let exp: Vec<_> = self.entries.iter().filter(|e| e.after != 0).collect();
        if self.entries.is_empty() || self.entries.len() > 100 || tables.len() != exp.len() {
            return Err(DbError::Corruption("DDL target mismatch".into()));
        }
        let mut seen = std::collections::HashSet::with_capacity(tables.len());
        for m in tables {
            let key = (
                m.tenant_slug.to_ascii_lowercase(),
                m.db_name.to_ascii_lowercase(),
                m.schema.name.to_ascii_lowercase(),
            );
            if !seen.insert(key) {
                return Err(DbError::Corruption("duplicate DDL target".into()));
            }
            let ok = exp.iter().any(|e| {
                e.tenant.eq_ignore_ascii_case(&m.tenant_slug)
                    && e.db.eq_ignore_ascii_case(&m.db_name)
                    && e.name.eq_ignore_ascii_case(&m.schema.name)
                    && e.table_id == m.schema.table_id
                    && e.after == m.physical_id()
            });
            if !ok {
                return Err(DbError::Corruption("DDL target mismatch".into()));
            }
        }
        Ok(())
    }
}
