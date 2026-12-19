//! A page must hold both channel capacity and byte credits. Credits belong to
//! the message (not the sender) so cancellation cannot leak a reservation.
use simpledb_common::{DbError, DbResult, Row};
use simpledb_sql::{QueryQos, qos::approx_row_bytes};
use std::sync::{Arc, atomic::Ordering::Relaxed};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

pub(crate) struct Page {
    pub rows: Vec<Row>,
    _reservation: Reservation,
}

struct Reservation {
    _credits: OwnedSemaphorePermit,
    qos: QueryQos,
    bytes: u64,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.qos.release_mem(self.bytes);
    }
}

#[derive(Clone)]
pub(crate) struct Producer {
    pub errors: mpsc::Sender<DbResult<Page>>,
    credits: Arc<Semaphore>,
    limit: u32,
    pub qos: QueryQos,
}
impl Producer {
    pub fn channel(qos: &QueryQos) -> (Self, mpsc::Receiver<DbResult<Page>>) {
        let (errors, rx) = mpsc::channel(16);
        let limit = (qos.max_query_memory_bytes() / 8).clamp(1, 8 << 20) as u32;
        (
            Self {
                errors,
                credits: Arc::new(Semaphore::new(limit as usize)),
                limit,
                qos: qos.clone(),
            },
            rx,
        )
    }
    pub fn is_closed(&self) -> bool {
        self.errors.is_closed()
    }
    pub async fn push(&self, rows: Vec<Row>) -> DbResult<bool> {
        let bytes = rows.iter().map(|r| approx_row_bytes(r)).sum::<u64>();
        // A single large row/page takes the whole lane. It still has to fit
        // the real query/tenant/node budgets, even if larger than this window.
        let need = bytes.min(self.limit as u64) as u32;
        let permits = tokio::select! {
            _=self.errors.closed()=>return Ok(false),
            _=tokio::time::sleep_until(self.qos.deadline.into())=>return Err(DbError::QueryLimitExceeded("scan exchange timed out".into())),
            p=self.credits.clone().acquire_many_owned(need)=>p.expect("private semaphore is never closed"),
        };
        self.qos.try_alloc(bytes)?;
        let hold = Reservation {
            _credits: permits,
            qos: self.qos.clone(),
            bytes,
        };
        let profile = &self.qos.profile().exchange;
        let used = self.limit as u64 - self.credits.available_permits() as u64;
        profile.peak_queue_bytes.fetch_max(used.max(bytes), Relaxed);
        profile.pages.fetch_add(1, Relaxed);
        profile.rows.fetch_add(rows.len() as u64, Relaxed);
        let page = Page {
            rows,
            _reservation: hold,
        };
        let sent = tokio::time::timeout_at(self.qos.deadline.into(), self.errors.send(Ok(page)))
            .await
            .map_err(|_| DbError::QueryLimitExceeded("scan exchange timed out".into()))?;
        Ok(sent.is_ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::{Datum, TenantContext};
    fn qos() -> QueryQos {
        let mut tenant = TenantContext::default_tenant();
        tenant.quota.max_query_memory_bytes = 64 * 1024;
        QueryQos::new(&tenant, std::time::Duration::from_secs(3), Arc::default())
    }
    #[tokio::test]
    async fn backpressure_and_cancel_return_all_page_charges() {
        let q = qos();
        let (tx, mut rx) = Producer::channel(&q);
        let page = || vec![vec![Datum::String("x".repeat(10000))]];
        assert!(tx.push(page()).await.unwrap());
        let pending = tx.push(page());
        tokio::pin!(pending);
        assert!(futures::poll!(&mut pending).is_pending());
        assert!(q.used_bytes() >= 10000);
        drop(rx.recv().await.unwrap().unwrap());
        assert!(pending.await.unwrap());
        drop(rx);
        assert_eq!(q.used_bytes(), 0);
        assert!(!tx.push(page()).await.unwrap());
        assert_eq!(q.used_bytes(), 0);
    }
    #[tokio::test]
    async fn oversized_scan_pages_do_not_bypass_the_query_limit() {
        let q = qos();
        let (tx, _rx) = Producer::channel(&q);
        assert!(matches!(
            tx.push(vec![vec![Datum::String("x".repeat(70_000))]]).await,
            Err(DbError::QueryLimitExceeded(_))
        ));
        assert_eq!(q.used_bytes(), 0);
    }
}
