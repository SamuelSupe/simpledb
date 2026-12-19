use super::*;

/// Preserve tombstones for first-write conflict checks. A missing value and
/// an observed deletion have the same SQL row result but different versions.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub enum PointVersion {
    Missing,
    Deleted(u64),
    Value(u64, B),
}
impl PointVersion {
    pub fn version(&self) -> Option<u64> {
        match self {
            Self::Missing => None,
            Self::Deleted(at) | Self::Value(at, _) => Some(*at),
        }
    }
    pub fn row(&self) -> Option<(u64, B)> {
        match self {
            Self::Value(at, b) => Some((*at, b.clone())),
            _ => None,
        }
    }
}

/// Stable read upper bound captured after the caller's ReadIndex and visibility checks.
pub struct DataView {
    core: Arc<LsmCore>,
    limit: u64,
}
impl DataView {
    pub(super) fn new(core: Arc<LsmCore>, limit: u64) -> Self {
        Self { core, limit }
    }
    fn ensure_visible(&self, ts: u64) -> R<()> {
        if ts > self.limit {
            return Err(E::ReplicaStale {
                local_lsn: self.limit,
                required_lsn: ts,
            });
        }
        Ok(())
    }
    /// Read the exact version once under the same snapshot as a certified
    /// barrier. Large rows fall back to the normal, separately budgeted path.
    pub async fn small_point(&self, key: &[u8], ts: u64) -> R<Option<PointVersion>> {
        self.ensure_visible(ts)?;
        let value = match self.core.read_entry(key, ts).await? {
            None => PointVersion::Missing,
            Some((at, Ev::Delete)) => PointVersion::Deleted(at),
            Some((at, Ev::Put(v))) if v.len() <= 4096 => {
                PointVersion::Value(at, B::copy_from_slice(&v))
            }
            Some((_, Ev::Put(_))) => return Ok(None),
        };
        Ok(Some(value))
    }
    pub fn limit(&self) -> u64 {
        self.limit
    }
}

impl_storage_engine! {
    DataView,native,core,{
        fn direct_cell_rows(&self) -> bool { true }
        fn writer_epoch(&self)->Epoch{self.core.state.read().2.writer_epoch}
        fn readable_lsn(&self)->Option<Lsn>{Some(self.limit)}
        async fn wait_for_lsn(&self,want:u64,_timeout:Duration)->R<Lsn>{self.ensure_visible(want)?;Ok(self.limit)}
        fn metrics_snapshot(&self)->StorageMetricsSnapshot{self.core.base_metrics((self.limit,self.writer_epoch(),0,0,0))}
        async fn visit_raw_puts(&self,s:&[u8],e:&[u8],ts:u64,f:VisFn<'_>)->R<()>{
            self.ensure_visible(ts)?;self.core.visit_puts(s,e,ts,f).await
        }
        async fn visit_raw_puts_with_lsn(&self,s:&[u8],e:&[u8],ts:u64,f:VisLsnFn<'_>)->R<()>{
            self.ensure_visible(ts)?;self.core.visit_puts_with_lsn(s,e,ts,f).await
        }
        async fn visit_raw_puts_seek(&self,s:&[u8],e:&[u8],ts:u64,f:VisSeekFn<'_>)->R<()>{
            self.ensure_visible(ts)?;self.core.visit_puts_seek(s,e,ts,f).await
        }
        async fn visit_raw_puts_seek_opts(&self,s:&[u8],e:&[u8],ts:u64,opts:&crate::sstable::ScanOpts,f:VisSeekFn<'_>)->R<()>{
            self.ensure_visible(ts)?;self.core.visit_puts_seek_opts(s,e,ts,opts,f).await
        }
        async fn try_visit_pax_or_kv_opts(
            &self,
            s: &[u8],
            e: &[u8],
            ts: u64,
            opts: &crate::sstable::ScanOpts,
            mvcc_read_ts: Option<(u64, &mut crate::sstable::MvccPaxState)>,
            on_item: VisPaxItemFn<'_>,
        ) -> R<bool> {
            self.ensure_visible(ts)?;
            self.core
                .try_visit_pax_or_kv_opts(s, e, ts, opts, mvcc_read_ts, on_item)
                .await
        }
    }
}
