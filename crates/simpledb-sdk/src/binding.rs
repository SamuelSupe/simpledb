//! Immutable identity shared by a connection pool and all of its descendants.
//! Invalidating one generation is permanent. Reconnection builds a fresh pool.
use super::*;
use simpledb_common::native::{GENERATION_MISMATCH, HEADER_CLUSTER, HEADER_GENERATION};
use tokio::sync::watch;

#[derive(Clone, Debug)]
pub struct SessionBinding {
    identity: Option<ClusterIdentity>,
    closed: Arc<watch::Sender<bool>>,
    verified_targets: Arc<std::sync::RwLock<std::collections::HashSet<String>>>,
}

impl SessionBinding {
    pub fn standalone() -> Self {
        Self {
            identity: None,
            closed: Arc::new(watch::channel(false).0),
            verified_targets: Arc::new(std::sync::RwLock::new(std::collections::HashSet::new())),
        }
    }
    pub fn identity(&self) -> Option<ClusterIdentity> {
        self.identity
    }
    pub fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }
    pub fn retire(&self) {
        self.closed.send_replace(true);
    }
    fn mismatch(&self, key: Option<&str>) -> SdkError {
        SdkError::GenerationMismatch {
            identity: self.identity,
            idempotency_key: key.map(str::to_owned),
        }
    }
    pub fn ensure_current(&self, key: Option<&str>) -> SdkResult<()> {
        if self.is_closed() {
            return Err(self.mismatch(key));
        }
        Ok(())
    }
    pub(crate) fn current<T>(&self, key: Option<&str>, f: impl FnOnce() -> T) -> SdkResult<T> {
        let stopped = self.closed.borrow();
        if *stopped {
            return Err(self.mismatch(key));
        }
        Ok(f())
    }
    pub async fn guard<T>(
        &self,
        key: Option<&str>,
        work: impl Future<Output = SdkResult<T>>,
    ) -> SdkResult<T> {
        let mut changed = self.closed.subscribe();
        self.ensure_current(key)?;
        tokio::select! {biased;
            _=changed.changed()=>Err(self.mismatch(key)),
            result=work=>{self.ensure_current(key)?; result}
        }
    }
    pub fn validate(&self, h: &HeaderMap, key: Option<&str>) -> SdkResult<()> {
        let single = |name: &'static str| {
            let mut values = h.get_all(name).iter();
            let v = values.next()?.to_str().ok()?;
            values.next().is_none().then_some(v)
        };
        let same = match self.identity {
            None => !h.contains_key(HEADER_CLUSTER) && !h.contains_key(HEADER_GENERATION),
            Some(id) => id.matches(single(HEADER_CLUSTER), single(HEADER_GENERATION)),
        };
        if !same {
            self.retire()
        }
        self.ensure_current(key)
    }
    pub fn check_error(&self, status: u16, body: &[u8], key: Option<&str>) -> SdkResult<()> {
        if status == 409
            && serde_json::from_slice::<Value>(body)
                .is_ok_and(|v| v["error"]["code"] == GENERATION_MISMATCH)
        {
            self.retire();
        }
        self.ensure_current(key)
    }
    /// The trusted discovery endpoint never executes business SQL. Optional discovery
    /// accepts a plain 404/405 only when native mode was not requested.
    pub async fn discover(
        http: &reqwest::Client,
        base: &str,
        require_native: bool,
    ) -> SdkResult<Self> {
        let u = format!("{}/v1/identity", base.trim_end_matches('/'));
        let resp = http.get(&u).timeout(Duration::from_secs(10)).send().await?;
        if resp.url()
            != &reqwest::Url::parse(&u).map_err(|e| cfg_err("invalid discovery URL", e))?
        {
            return Err(SdkError::Protocol("unexpected discovery redirect".into()));
        }
        let mut binding = Self::standalone();
        if !require_native && matches!(resp.status().as_u16(), 404 | 405) {
            binding.validate(resp.headers(), None)?;
            return Ok(binding);
        }
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let body = read_resp_bounded(resp, 4096, false).await?;
        if status != 200 {
            return Err(parse_server_error(status, &body));
        }
        let identity: ClusterIdentity = serde_json::from_slice(&body)
            .map_err(|e| proto_err("invalid discovery identity", e))?;
        if identity.cluster_uuid.is_nil() || identity.generation == 0 {
            return Err(SdkError::Protocol("invalid discovery identity".into()));
        }
        binding.identity = Some(identity);
        binding.validate(&headers, None)?;
        Ok(binding)
    }
    // Initial replica reads may reuse discovery. A retry must check the
    // endpoint again even if a previous retry went to the same URL.
    pub(crate) async fn verify_replica(
        &self,
        http: &reqwest::Client,
        base: &str,
        key: Option<&str>,
    ) -> SdkResult<()> {
        if self.verified_targets.read().is_ok_and(|g| g.contains(base)) {
            return self.ensure_current(key);
        }
        self.verify_target(http, base, key).await?;
        if self.identity.is_some()
            && let Ok(mut g) = self.verified_targets.write()
        {
            g.insert(base.to_owned());
        }
        self.ensure_current(key)
    }

    /// Rediscover a native endpoint before retrying, preserving the original
    /// operation key if the cluster has changed generation.
    pub async fn verify_target(
        &self,
        http: &reqwest::Client,
        base: &str,
        key: Option<&str>,
    ) -> SdkResult<()> {
        self.ensure_current(key)?;
        if self.identity.is_some() {
            match Self::discover(http, base, true).await {
                Ok(peer) if peer.identity == self.identity => {}
                Ok(_) => self.retire(),
                Err(
                    SdkError::GenerationMismatch { .. }
                    | SdkError::Server {
                        http_status: 404 | 405 | 409,
                        ..
                    },
                ) => self.retire(),
                Err(e) => return Err(e),
            }
        }
        self.ensure_current(key)
    }
    pub async fn send(
        &self,
        mut request: reqwest::RequestBuilder,
        key: Option<&str>,
    ) -> SdkResult<reqwest::Response> {
        if let Some(id) = self.identity {
            request = request
                .header(HEADER_CLUSTER, id.cluster_uuid.to_string())
                .header(HEADER_GENERATION, id.generation);
        }
        let response = self.guard(key, async { Ok(request.send().await?) }).await?;
        self.validate(response.headers(), key)?;
        Ok(response)
    }
}
impl SimpleDbClientBuilder {
    pub async fn build_native(self) -> SdkResult<SimpleDbClient> {
        let mut client = self.build()?;
        let binding = SessionBinding::discover(&client.0.0, &client.0.2.base_url, true).await?;
        Arc::make_mut(&mut client.0).4 = binding;
        Ok(client)
    }
}
impl SimpleDbClient {
    pub fn cluster_identity(&self) -> Option<ClusterIdentity> {
        self.0.4.identity()
    }
    pub fn retire(&self) {
        self.0.4.retire();
    }
    pub async fn lookup_receipt(
        &self,
        source: ClusterIdentity,
        scope: &str,
        key: &str,
        digest: &str,
    ) -> SdkResult<Value> {
        let mut headers = self.base_headers(None, None, None, false)?;
        headers.remove("x-db-min-global-ts");
        let body = json!({"source":source,"scope":scope,"key":key,"digest":digest});
        self.post("/v1/recovery/lookup", headers, &body, None, false)
            .await
    }
}
