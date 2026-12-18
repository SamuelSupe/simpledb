use super::*;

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
    }
}
