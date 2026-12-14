//! Multi-endpoint CDN scheduler.
//!
//! Every content server from `GetServersForSteamPipe` is expanded into one endpoint per
//! resolved IP address, each with its own HTTP connection pool. Requests for chunks of the
//! same file are spread over all active endpoints at once; an endpoint's share follows its
//! measured speed (EWMA of normalised request time × outstanding requests), so a node that
//! throttles per connection or per IP gets less work instead of stalling the download.
//! Failing endpoints are cooled down or disabled, slow requests are hedged on a second
//! endpoint, and 403s trigger a CDN auth token request as in DepotDownloader.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, OnceLock};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures::StreamExt;
use futures::future::{Either, select};
use parking_lot::Mutex;
use rustls_platform_verifier::BuilderVerifierExt;
use tokio::sync::{Notify, OnceCell, Semaphore};

use crate::error::{Error, Result};
use crate::steam::client::{CdnServerInfo, SteamClient};
use crate::store::AccountSettingsStore;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const BODY_TIMEOUT: Duration = Duration::from_secs(60);
const EWMA_ALPHA: f64 = 0.2;
const REFERENCE_SIZE: f64 = 1024.0 * 1024.0;
const MAX_ATTEMPTS: usize = 16;
const LANCACHE_HOST: &str = "lancache.steamcontent.com";

pub(crate) fn backoff_delay(attempt: usize, base: Duration, max: Duration) -> Duration {
    if attempt == 0 {
        return Duration::ZERO;
    }
    let shift = (attempt - 1).min(16) as u32;
    let factor = 1u32 << shift;
    base.saturating_mul(factor).min(max)
}

pub(crate) fn jittered_backoff(attempt: usize, base: Duration, max: Duration) -> Duration {
    let d = backoff_delay(attempt, base, max);
    if d.is_zero() {
        return d;
    }
    let jitter: f64 = rand::Rng::gen_range(&mut rand::thread_rng(), 0.75..=1.25);
    Duration::from_secs_f64((d.as_secs_f64() * jitter).min(max.as_secs_f64()))
}

#[derive(Clone, Debug)]
pub struct PoolConfig {
    /// Endpoints used concurrently (host × IP pairs).
    pub max_servers: usize,
    /// Concurrent requests per endpoint.
    pub per_server: usize,
    pub ipv6: bool,
    pub lancache: bool,
    pub hedge: bool,
    /// Restrict to these CDN host names (empty = all).
    pub only_hosts: Vec<String>,
}

#[derive(Default)]
struct EndpointState {
    /// EWMA of seconds per MiB for a single request on this endpoint.
    ewma_secs_per_mib: f64,
    samples: u64,
    consecutive_failures: u32,
    throttle_streak: u32,
    cooldowns: u32,
    cooldown_until: Option<Instant>,
    disabled: bool,
    /// Depots for which this endpoint answered 401/403 even with an auth token.
    forbidden_depots: HashSet<u32>,
}

pub struct Endpoint {
    pub id: usize,
    pub host: String,
    pub vhost: String,
    pub addr: Option<SocketAddr>,
    pub https: bool,
    per_server: usize,
    lancache: bool,
    client: OnceLock<std::result::Result<reqwest::Client, String>>,
    inflight: AtomicUsize,
    pub bytes: AtomicU64,
    pub requests: AtomicU64,
    state: Mutex<EndpointState>,
}

impl Endpoint {
    pub fn label(&self) -> String {
        match self.addr {
            Some(a) => format!("{} ({})", self.vhost, a.ip()),
            None => self.vhost.clone(),
        }
    }

    fn client(&self) -> Result<&reqwest::Client> {
        self.client
            .get_or_init(|| {
                build_client(&self.vhost, self.addr, self.per_server, self.lancache)
                    .map_err(|e| e.to_string())
            })
            .as_ref()
            .map_err(|e| Error::other(e.clone()))
    }
}

struct Proxy {
    https: bool,
    vhost: String,
    template: String,
}

type TokenCell = Arc<OnceCell<Option<String>>>;

pub struct CdnPool {
    steam: Arc<SteamClient>,
    endpoints: Vec<Arc<Endpoint>>,
    active: Mutex<Vec<usize>>,
    standby: Mutex<Vec<usize>>,
    slot_freed: Notify,
    cfg: PoolConfig,
    proxy: Option<Proxy>,
    lancache: bool,
    tokens: Mutex<HashMap<(u32, String), TokenCell>>,
    hedges: Semaphore,
}

/// A reserved request slot on an endpoint; frees the slot when dropped.
pub struct Slot {
    pool: Arc<CdnPool>,
    pub endpoint: Arc<Endpoint>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.endpoint.inflight.fetch_sub(1, Ordering::AcqRel);
        self.pool.slot_freed.notify_waiters();
    }
}

/// Which depot a request belongs to (for CDN auth tokens).
#[derive(Clone, Copy, Debug)]
pub struct DepotRef {
    pub app_id: u32,
    pub depot_id: u32,
}

enum Outcome {
    Ok(Vec<u8>),
    /// Retry elsewhere; the endpoint is not at fault.
    NotFound,
    Forbidden(u16),
    Failed(Error),
}

pub fn user_agent() -> String {
    format!("DepotDownloader-rs/{}", env!("CARGO_PKG_VERSION"))
}

static BASE_TLS: OnceLock<std::result::Result<rustls::ClientConfig, String>> = OnceLock::new();

fn base_tls_config() -> std::result::Result<&'static rustls::ClientConfig, String> {
    BASE_TLS
        .get_or_init(|| {
            let provider = rustls::crypto::CryptoProvider::get_default()
                .cloned()
                .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
            let builder = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| format!("TLS protocol configuration failed: {e}"))?
                .with_platform_verifier()
                .map_err(|e| format!("TLS verifier initialization failed: {e}"))?;
            Ok(builder.with_no_client_auth())
        })
        .as_ref()
        .map_err(Clone::clone)
}

/// Return a `rustls::ClientConfig` sharing the process-wide OS certificate verifier.
pub fn shared_tls_config(http1_only: bool) -> Result<rustls::ClientConfig> {
    let mut cfg = base_tls_config().map_err(Error::other)?.clone();
    cfg.resumption = rustls::client::Resumption::in_memory_sessions(32);
    cfg.alpn_protocols = if http1_only {
        vec![b"http/1.1".to_vec()]
    } else {
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    };
    Ok(cfg)
}

fn build_client(host: &str, addr: Option<SocketAddr>, per_server: usize, lancache: bool) -> Result<reqwest::Client> {
    let mut b = reqwest::Client::builder()
        .user_agent(if lancache { "Valve/Steam HTTP Client 1.0".to_string() } else { user_agent() })
        .tls_backend_preconfigured(shared_tls_config(true)?)
        .http1_only()
        .tcp_nodelay(true)
        .tcp_keepalive(Duration::from_secs(60))
        .connect_timeout(Duration::from_secs(10))
        .pool_idle_timeout(Duration::from_secs(90))
        .pool_max_idle_per_host(per_server.max(1));
    if let Some(addr) = addr {
        b = b.resolve(host, addr);
    }
    Ok(b.build()?)
}

async fn resolve(host: &str, port: u16, ipv6: bool) -> Vec<SocketAddr> {
    match tokio::net::lookup_host((host, port)).await {
        Ok(addrs) => {
            let mut v: Vec<SocketAddr> = addrs.filter(|a| ipv6 || a.is_ipv4()).collect();
            v.sort();
            v.dedup();
            v
        }
        Err(e) => {
            tracing::debug!("DNS lookup for {host} failed: {e}");
            Vec::new()
        }
    }
}

fn is_private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback() || v4.is_private() || v4.is_link_local(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || (v6.segments()[0] & 0xfe00) == 0xfc00 || (v6.segments()[0] & 0xffc0) == 0xfe80
        }
    }
}

/// True if `lancache.steamcontent.com` resolves to a private address (a local Lancache).
pub async fn detect_lancache() -> Option<IpAddr> {
    let addrs = resolve(LANCACHE_HOST, 80, true).await;
    addrs.into_iter().map(|a| a.ip()).find(|ip| is_private(*ip))
}

impl CdnPool {
    pub async fn new(
        steam: Arc<SteamClient>,
        app_id: u32,
        cfg: PoolConfig,
        accounts: &AccountSettingsStore,
        lancache_ip: Option<IpAddr>,
    ) -> Result<Arc<CdnPool>> {
        let servers = steam.servers_for_steampipe().await?;
        let proxy = servers.iter().find(|s| s.use_as_proxy).map(|s| Proxy {
            https: s.https,
            vhost: s.vhost.clone(),
            template: s.proxy_request_path_template.clone(),
        });

        let mut eligible: Vec<CdnServerInfo> = servers
            .into_iter()
            .filter(|s| s.allowed_app_ids.is_empty() || s.allowed_app_ids.contains(&app_id))
            .filter(|s| s.kind == "SteamCache" || s.kind == "CDN")
            .filter(|s| {
                cfg.only_hosts.is_empty()
                    || cfg
                        .only_hosts
                        .iter()
                        .any(|h| h.eq_ignore_ascii_case(&s.host) || h.eq_ignore_ascii_case(&s.vhost))
            })
            .collect();
        eligible.sort_by(|a, b| {
            accounts
                .server_penalty(&a.host)
                .cmp(&accounts.server_penalty(&b.host))
                .then(a.weighted_load.total_cmp(&b.weighted_load))
        });
        let mut seen = HashSet::new();
        eligible.retain(|s| seen.insert(s.vhost.to_ascii_lowercase()));

        if eligible.is_empty() {
            return Err(Error::other("Failed to retrieve any download servers."));
        }

        // Expand every server into one endpoint per IP, bounding DNS lookup concurrency.
        let lookups = eligible.iter().map(|s| {
            let port = if lancache_ip.is_some() { 80 } else if s.https { 443 } else { 80 };
            let host = s.vhost.clone();
            let ipv6 = cfg.ipv6;
            async move {
                match lancache_ip {
                    Some(ip) => vec![SocketAddr::new(ip, 80)],
                    None => resolve(&host, port, ipv6).await,
                }
            }
        });
        let resolved: Vec<Vec<SocketAddr>> = futures::stream::iter(lookups).buffered(8).collect().await;

        // Interleave IPs across servers so the first N endpoints cover as many hosts as possible.
        let mut per_server: Vec<Vec<(CdnServerInfo, Option<SocketAddr>)>> = Vec::new();
        for (server, addrs) in eligible.into_iter().zip(resolved) {
            if addrs.is_empty() {
                // Let the HTTP client resolve it itself (e.g. resolver differences).
                per_server.push(vec![(server, None)]);
            } else {
                per_server.push(addrs.into_iter().map(|a| (server.clone(), Some(a))).collect());
            }
        }
        let mut ordered = Vec::new();
        let longest = per_server.iter().map(Vec::len).max().unwrap_or(0);
        for i in 0..longest {
            for list in &per_server {
                if let Some(item) = list.get(i) {
                    ordered.push(item.clone());
                }
            }
        }

        // Fail fast if TLS verifier setup fails before spinning up endpoint slots.
        shared_tls_config(true)?;
        let mut endpoints = Vec::with_capacity(ordered.len());
        for (id, (server, addr)) in ordered.into_iter().enumerate() {
            let https = server.https && lancache_ip.is_none();
            endpoints.push(Arc::new(Endpoint {
                id,
                host: server.host.clone(),
                vhost: server.vhost.clone(),
                addr,
                https,
                per_server: cfg.per_server,
                lancache: lancache_ip.is_some(),
                client: OnceLock::new(),
                inflight: AtomicUsize::new(0),
                bytes: AtomicU64::new(0),
                requests: AtomicU64::new(0),
                state: Mutex::new(EndpointState::default()),
            }));
        }

        let max_servers = cfg.max_servers.max(1).min(endpoints.len());
        let active: Vec<usize> = (0..max_servers).collect();
        let standby: Vec<usize> = (max_servers..endpoints.len()).collect();
        let hedge_budget = (cfg.per_server * max_servers / 4).max(2);

        let pool = Arc::new(CdnPool {
            steam,
            endpoints,
            active: Mutex::new(active),
            standby: Mutex::new(standby),
            slot_freed: Notify::new(),
            lancache: lancache_ip.is_some(),
            cfg,
            proxy,
            tokens: Mutex::new(HashMap::new()),
            hedges: Semaphore::new(hedge_budget),
        });
        Ok(pool)
    }

    pub fn endpoints(&self) -> &[Arc<Endpoint>] {
        &self.endpoints
    }

    pub fn active_endpoints(&self) -> Vec<Arc<Endpoint>> {
        self.active.lock().iter().map(|&i| self.endpoints[i].clone()).collect()
    }

    /// Total request capacity of the active endpoints.
    pub fn capacity(&self) -> usize {
        self.active.lock().len() * self.cfg.per_server
    }

    fn baseline_secs_per_mib(&self) -> f64 {
        let mut known: Vec<f64> = self
            .endpoints
            .iter()
            .filter_map(|e| {
                let s = e.state.lock();
                (s.samples > 0).then_some(s.ewma_secs_per_mib)
            })
            .collect();
        if known.is_empty() {
            return 0.5;
        }
        known.sort_by(|a, b| a.total_cmp(b));
        known[known.len() / 2]
    }

    /// Pick the endpoint with the lowest expected completion time and reserve a slot on it.
    fn try_pick(self: &Arc<Self>, exclude: &[usize], depot_id: u32) -> Option<Slot> {
        let now = Instant::now();
        let baseline = self.baseline_secs_per_mib();
        let active = self.active.lock().clone();
        let mut best: Option<(f64, &Arc<Endpoint>)> = None;
        for &i in &active {
            let ep = &self.endpoints[i];
            if exclude.contains(&i) {
                continue;
            }
            let score = {
                let s = ep.state.lock();
                if s.disabled || s.forbidden_depots.contains(&depot_id) {
                    continue;
                }
                if s.cooldown_until.is_some_and(|t| t > now) {
                    continue;
                }
                // Unmeasured endpoints look slightly better than average so they get explored.
                let speed = if s.samples == 0 { baseline * 0.8 } else { s.ewma_secs_per_mib };
                speed * (ep.inflight.load(Ordering::Acquire) + 1) as f64
            };
            if ep.inflight.load(Ordering::Acquire) >= self.cfg.per_server {
                continue;
            }
            if best.is_none_or(|(b, _)| score < b) {
                best = Some((score, ep));
            }
        }
        let (_, ep) = best?;
        // Reserve; another task may have raced us to the last slot.
        let prev = ep.inflight.fetch_add(1, Ordering::AcqRel);
        if prev >= self.cfg.per_server {
            ep.inflight.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(Slot {
            pool: self.clone(),
            endpoint: ep.clone(),
        })
    }

    /// Whether any active endpoint could serve `depot_id`, ignoring `exclude`.
    fn has_candidates(&self, exclude: &[usize], depot_id: u32) -> bool {
        self.active.lock().iter().any(|&i| {
            if exclude.contains(&i) {
                return false;
            }
            let s = self.endpoints[i].state.lock();
            !s.disabled && !s.forbidden_depots.contains(&depot_id)
        })
    }

    /// Wait for a free slot. Returns `None` when no endpoint outside `exclude` can serve the depot.
    pub async fn acquire(self: &Arc<Self>, exclude: &[usize], depot_id: u32) -> Option<Slot> {
        loop {
            let notified = self.slot_freed.notified();
            if let Some(slot) = self.try_pick(exclude, depot_id) {
                return Some(slot);
            }
            if !self.has_candidates(exclude, depot_id) {
                self.promote_standby();
                if !self.has_candidates(exclude, depot_id) {
                    return None;
                }
                continue;
            }
            // Also wake periodically so cooldowns can expire.
            let _ = tokio::time::timeout(Duration::from_millis(250), notified).await;
        }
    }

    fn promote_standby(&self) {
        let mut active = self.active.lock();
        let mut standby = self.standby.lock();
        active.retain(|&i| !self.endpoints[i].state.lock().disabled);
        while active.len() < self.cfg.max_servers.max(1) {
            let Some(next) = (!standby.is_empty()).then(|| standby.remove(0)) else { break };
            tracing::debug!("activating standby CDN endpoint {}", self.endpoints[next].label());
            active.push(next);
        }
    }

    fn record_success(&self, ep: &Endpoint, size: usize, elapsed: Duration) {
        ep.bytes.fetch_add(size as u64, Ordering::Relaxed);
        ep.requests.fetch_add(1, Ordering::Relaxed);
        let norm = elapsed.as_secs_f64() * REFERENCE_SIZE / (size.max(64 * 1024) as f64);
        let mut s = ep.state.lock();
        s.ewma_secs_per_mib = if s.samples == 0 {
            norm
        } else {
            s.ewma_secs_per_mib * (1.0 - EWMA_ALPHA) + norm * EWMA_ALPHA
        };
        s.samples += 1;
        s.consecutive_failures = 0;
        s.throttle_streak = 0;
        s.cooldowns = 0;
    }

    fn record_failure(&self, ep: &Endpoint, err: &str) {
        let disable = {
            let mut s = ep.state.lock();
            s.consecutive_failures += 1;
            // Penalise the speed estimate so the scheduler backs off right away.
            s.ewma_secs_per_mib = (s.ewma_secs_per_mib.max(0.5)) * 2.0;
            s.samples = s.samples.max(1);
            if s.consecutive_failures >= 3 {
                s.cooldowns += 1;
                s.consecutive_failures = 0;
                if s.cooldowns >= 5 {
                    s.disabled = true;
                } else {
                    let secs = 5u64 << s.cooldowns.min(4);
                    s.cooldown_until = Some(Instant::now() + Duration::from_secs(secs));
                    tracing::debug!("cooling down {} for {secs}s after: {err}", ep.label());
                }
            }
            s.disabled
        };
        if disable {
            eprintln!("Disabling CDN endpoint {} after repeated failures ({err})", ep.label());
            self.promote_standby();
        }
    }

    fn record_throttled(&self, ep: &Endpoint) {
        let mut s = ep.state.lock();
        s.throttle_streak = s.throttle_streak.saturating_add(1);
        let secs = (5u64 << s.throttle_streak.min(4)).min(60);
        s.cooldown_until = Some(Instant::now() + Duration::from_secs(secs));
        s.ewma_secs_per_mib = s.ewma_secs_per_mib.max(0.5) * 1.5;
        tracing::debug!("throttled {}; cooling down for {secs}s", ep.label());
    }

    /// The penalty applied when a chunk from this endpoint fails verification.
    pub fn report_corrupt(&self, endpoint_id: usize) {
        if let Some(ep) = self.endpoints.get(endpoint_id) {
            self.record_failure(ep, "corrupt chunk");
        }
    }

    async fn auth_token(&self, depot: DepotRef, host: &str, refresh: bool) -> Option<String> {
        let key = (depot.depot_id, host.to_string());
        let cell = {
            let mut tokens = self.tokens.lock();
            if refresh {
                tokens.remove(&key);
            }
            tokens.entry(key).or_insert_with(|| Arc::new(OnceCell::new())).clone()
        };
        cell.get_or_init(|| async {
            match self.steam.cdn_auth_token(depot.app_id, depot.depot_id, host).await {
                Ok((res, token, exp)) if res.is_ok() => {
                    tracing::debug!("Got CDN auth token for {host} (expires {exp})");
                    Some(token)
                }
                Ok((res, _, _)) => {
                    tracing::debug!("CDN auth token for {host} denied: {res}");
                    None
                }
                Err(e) => {
                    tracing::debug!("CDN auth token request for {host} failed: {e}");
                    None
                }
            }
        })
        .await
        .clone()
    }

    fn cached_token(&self, depot: DepotRef, host: &str) -> Option<String> {
        self.tokens
            .lock()
            .get(&(depot.depot_id, host.to_string()))
            .and_then(|c| c.get().cloned().flatten())
    }

    fn url(&self, ep: &Endpoint, path: &str, token: Option<&str>) -> String {
        let query = match token {
            Some(t) if t.starts_with('?') => t.to_string(),
            Some(t) if !t.is_empty() => format!("?{t}"),
            _ => String::new(),
        };
        if self.lancache {
            // Host header (= vhost) selects the upstream; the client is pinned to the cache IP.
            return format!("http://{}/{path}{query}", ep.vhost);
        }
        let scheme = if ep.https { "https" } else { "http" };
        match &self.proxy {
            Some(p) if !p.template.is_empty() => {
                let rewritten = p
                    .template
                    .replace("%host%", &ep.vhost)
                    .replace("%path%", &format!("/{path}"));
                let scheme = if p.https { "https" } else { "http" };
                format!("{scheme}://{}/{}{query}", p.vhost, rewritten.trim_start_matches('/'))
            }
            _ => format!("{scheme}://{}/{path}{query}", ep.vhost),
        }
    }

    async fn get_once(&self, ep: &Endpoint, path: &str, token: Option<&str>, expected_len: Option<u64>) -> Outcome {
        let client = match ep.client() {
            Ok(c) => c,
            Err(e) => return Outcome::Failed(e),
        };
        let url = self.url(ep, path, token);
        let req = client.get(&url);
        let resp = match tokio::time::timeout(REQUEST_TIMEOUT, req.send()).await {
            Err(_) => return Outcome::Failed(Error::Timeout(format!("{} did not respond", ep.label()))),
            Ok(Err(e)) => return Outcome::Failed(Error::Http(e)),
            Ok(Ok(r)) => r,
        };
        let status = resp.status().as_u16();
        match status {
            200..=299 => {}
            404 => return Outcome::NotFound,
            401 | 403 => return Outcome::Forbidden(status),
            _ => {
                return Outcome::Failed(Error::HttpStatus {
                    status,
                    host: ep.label(),
                });
            }
        }

        let content_len = resp.content_length();
        if let (Some(cl), Some(exp)) = (content_len, expected_len)
            && exp > 0
            && cl != exp
        {
            return Outcome::Failed(Error::Corrupt(format!(
                "Content-Length mismatch from {} (was {cl}, should be {exp})",
                ep.label()
            )));
        }
        let cap = content_len
            .or(expected_len)
            .unwrap_or(64 * 1024)
            .min(16 * 1024 * 1024) as usize;
        let body = async {
            let mut resp = resp;
            let mut buf = Vec::with_capacity(cap);
            while let Some(part) = resp.chunk().await? {
                buf.extend_from_slice(&part);
            }
            Ok::<_, reqwest::Error>(buf)
        };
        let data = match tokio::time::timeout(BODY_TIMEOUT, body).await {
            Err(_) => return Outcome::Failed(Error::Timeout(format!("body from {}", ep.label()))),
            Ok(Err(e)) => return Outcome::Failed(Error::Http(e)),
            Ok(Ok(d)) => d,
        };
        if let Some(cl) = content_len
            && data.len() as u64 != cl
        {
            return Outcome::Failed(Error::Corrupt(format!(
                "length mismatch from {} (got {}, expected {cl})",
                ep.label(),
                data.len()
            )));
        }
        Outcome::Ok(data)
    }

    /// One request on a reserved slot, including the 403 → auth token → retry dance.
    async fn fetch_on(self: &Arc<Self>, slot: Slot, depot: DepotRef, path: &str, expected_len: Option<u64>) -> (usize, Result<Vec<u8>, Outcome>) {
        let ep = slot.endpoint.clone();
        let mut token = self.cached_token(depot, &ep.host);
        let mut tried_token = false;
        loop {
            let start = Instant::now();
            match self.get_once(&ep, path, token.as_deref(), expected_len).await {
                Outcome::Ok(data) => {
                    self.record_success(&ep, data.len(), start.elapsed());
                    drop(slot);
                    return (ep.id, Ok(data));
                }
                Outcome::Forbidden(code) if !tried_token => {
                    tried_token = true;
                    token = self.auth_token(depot, &ep.host, token.is_some()).await;
                    if token.is_none() {
                        drop(slot);
                        return (ep.id, Err(Outcome::Forbidden(code)));
                    }
                }
                Outcome::Forbidden(code) => {
                    drop(slot);
                    return (ep.id, Err(Outcome::Forbidden(code)));
                }
                other => {
                    drop(slot);
                    return (ep.id, Err(other));
                }
            }
        }
    }

    fn hedge_delay(&self, expected_len: Option<u64>) -> Duration {
        let size = expected_len.unwrap_or(1 << 20).max(64 * 1024) as f64;
        let typical = self.baseline_secs_per_mib() * size / REFERENCE_SIZE;
        Duration::from_secs_f64((typical * 4.0).clamp(1.5, 20.0))
    }

    /// Download `path` with retries across endpoints. Returns the data and the endpoint id.
    pub async fn download(self: &Arc<Self>, depot: DepotRef, path: &str, expected_len: Option<u64>, mut exclude: Vec<usize>) -> Result<(Vec<u8>, usize)> {
        let mut last_err: Option<Error> = None;
        let mut not_found = 0usize;
        let mut cycles = 0usize;
        for attempt in 0..MAX_ATTEMPTS {
            let Some(slot) = self.acquire(&exclude, depot.depot_id).await else {
                if !exclude.is_empty() && attempt + 1 < MAX_ATTEMPTS {
                    // Every endpoint was tried; give them all another chance after backing off.
                    exclude.clear();
                    cycles += 1;
                    let delay = jittered_backoff(cycles, Duration::from_secs(1), Duration::from_secs(30));
                    tracing::debug!("all CDN endpoints tried for {path}; backing off {delay:?} before retry cycle {cycles}");
                    tokio::time::sleep(delay).await;
                    continue;
                }
                break;
            };

            let primary_id = slot.endpoint.id;
            let started = Instant::now();
            let primary = Box::pin(self.fetch_on(slot, depot, path, expected_len));
            let result = if self.cfg.hedge {
                let delay = Box::pin(tokio::time::sleep(self.hedge_delay(expected_len)));
                match select(primary, delay).await {
                    Either::Left((r, _)) => r,
                    Either::Right(((), primary)) => {
                        let hedge = Hedge { primary_id, started, depot, path, expected_len };
                        self.hedge(primary, hedge, &exclude).await
                    }
                }
            } else {
                primary.await
            };

            let (ep_id, outcome) = result;
            let ep = self.endpoints[ep_id].clone();
            let err = match outcome {
                Ok(data) => return Ok((data, ep_id)),
                Err(err) => err,
            };
            self.penalize(&ep, &err, depot.depot_id);
            match err {
                Outcome::NotFound => {
                    not_found += 1;
                    last_err = Some(Error::HttpStatus {
                        status: 404,
                        host: ep.label(),
                    });
                    if not_found >= 3 {
                        break;
                    }
                }
                Outcome::Forbidden(code) => {
                    last_err = Some(Error::HttpStatus {
                        status: code,
                        host: ep.label(),
                    });
                }
                Outcome::Failed(e) => {
                    tracing::debug!("{path} from {}: {e}", ep.label());
                    last_err = Some(e);
                }
                Outcome::Ok(_) => unreachable!(),
            }
            if !exclude.contains(&ep_id) {
                exclude.push(ep_id);
            }
        }
        Err(last_err.unwrap_or_else(|| Error::other("no CDN endpoint could serve the request")))
    }

    /// Update endpoint health after a failed request.
    fn penalize(&self, ep: &Endpoint, outcome: &Outcome, depot_id: u32) {
        match outcome {
            Outcome::Forbidden(_) => {
                ep.state.lock().forbidden_depots.insert(depot_id);
            }
            Outcome::Failed(e) if matches!(e.http_status(), Some(429 | 503)) => self.record_throttled(ep),
            Outcome::Failed(e) => self.record_failure(ep, &e.to_string()),
            Outcome::NotFound | Outcome::Ok(_) => {}
        }
    }

    /// A request that lost a hedge race took at least `elapsed`; make the estimate reflect that.
    fn record_slow(&self, ep: &Endpoint, expected_len: Option<u64>, elapsed: Duration) {
        let size = expected_len.unwrap_or(1 << 20).max(64 * 1024) as f64;
        let lower_bound = elapsed.as_secs_f64() * REFERENCE_SIZE / size;
        let mut s = ep.state.lock();
        let blended = if s.samples == 0 {
            lower_bound
        } else {
            s.ewma_secs_per_mib * (1.0 - EWMA_ALPHA) + lower_bound * EWMA_ALPHA
        };
        s.ewma_secs_per_mib = s.ewma_secs_per_mib.max(blended);
        s.samples = s.samples.max(1);
    }

    /// The primary request is slow: race it against a different endpoint if one is idle.
    async fn hedge<F>(self: &Arc<Self>, primary: F, h: Hedge<'_>, exclude: &[usize]) -> (usize, Result<Vec<u8>, Outcome>)
    where
        F: std::future::Future<Output = (usize, Result<Vec<u8>, Outcome>)> + Unpin,
    {
        let Ok(_permit) = self.hedges.try_acquire() else {
            return primary.await;
        };
        let mut avoid = exclude.to_vec();
        avoid.push(h.primary_id);
        let Some(slot) = self.try_pick(&avoid, h.depot.depot_id) else {
            return primary.await;
        };
        tracing::trace!("hedging {} away from {}", h.path, self.endpoints[h.primary_id].label());
        let secondary = Box::pin(self.fetch_on(slot, h.depot, h.path, h.expected_len));
        let (first, rest) = match select(primary, secondary).await {
            Either::Left((r, other)) => (r, Either::Left(other)),
            Either::Right((r, other)) => {
                // The secondary finished first; the primary is cancelled if it succeeded.
                if r.1.is_ok() {
                    self.record_slow(&self.endpoints[h.primary_id], h.expected_len, h.started.elapsed());
                }
                (r, Either::Right(other))
            }
        };
        if first.1.is_ok() {
            return first;
        }
        let second = match rest {
            Either::Left(secondary) => secondary.await,
            Either::Right(primary) => primary.await,
        };
        if second.1.is_ok() {
            if let Err(e) = &first.1 {
                self.penalize(&self.endpoints[first.0], e, h.depot.depot_id);
            }
            return second;
        }
        // Both failed: the caller penalises the one it gets back.
        if let Err(e) = &second.1 {
            self.penalize(&self.endpoints[second.0], e, h.depot.depot_id);
        }
        first
    }
}

/// What `hedge` needs to know about the request it races.
struct Hedge<'a> {
    primary_id: usize,
    started: Instant,
    depot: DepotRef,
    path: &'a str,
    expected_len: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_scales_exponentially_and_clamps() {
        let base = Duration::from_secs(1);
        let max = Duration::from_secs(30);
        assert_eq!(backoff_delay(0, base, max), Duration::ZERO);
        assert_eq!(backoff_delay(1, base, max), Duration::from_secs(1));
        assert_eq!(backoff_delay(2, base, max), Duration::from_secs(2));
        assert_eq!(backoff_delay(3, base, max), Duration::from_secs(4));
        assert_eq!(backoff_delay(5, base, max), Duration::from_secs(16));
        assert_eq!(backoff_delay(100, base, max), max);
    }

    #[test]
    fn jittered_backoff_stays_within_bounds() {
        let base = Duration::from_secs(2);
        let max = Duration::from_secs(30);
        assert_eq!(jittered_backoff(0, base, max), Duration::ZERO);
        for attempt in [1usize, 2, 4, 8] {
            let unjittered = backoff_delay(attempt, base, max).as_secs_f64();
            let min = unjittered * 0.75;
            let upper = (unjittered * 1.25).min(max.as_secs_f64());
            for _ in 0..32 {
                let d = jittered_backoff(attempt, base, max).as_secs_f64();
                assert!(d >= min - 1e-9 && d <= upper + 1e-9, "attempt {attempt}: {d} not in [{min}, {upper}]");
            }
        }
    }
}
