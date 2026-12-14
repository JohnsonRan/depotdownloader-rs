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
use std::error::Error as StdError;
use std::net::{IpAddr, SocketAddr};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use futures::StreamExt;
use futures::future::{Either, select};
use parking_lot::{Mutex, RwLock};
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
    let jitter: f64 = rand::RngExt::random_range(&mut rand::rng(), 0.75..=1.25);
    Duration::from_secs_f64((d.as_secs_f64() * jitter).min(max.as_secs_f64()))
}

#[derive(Clone, Debug)]
pub struct PoolConfig {
    /// Endpoints used concurrently (host × IP pairs).
    pub max_servers: usize,
    /// Base concurrent requests per endpoint.
    pub per_server: usize,
    /// Whether `-max-per-server` was explicitly specified (disables AIMD scaling above `per_server`).
    pub per_server_explicit: bool,
    /// Prefer IPv6 addresses before IPv4 when both are returned by DNS (default: OS order).
    pub prefer_ipv6: bool,
    pub lancache: bool,
    pub hedge: bool,
    /// Restrict to these CDN host names (empty = all).
    pub only_hosts: Vec<String>,
}

/// Bounded pool of reusable byte buffers to avoid repeated large heap/virtual-memory
/// allocations across chunk downloads and decompressions.
pub struct BufPool {
    free: Mutex<Vec<Vec<u8>>>,
    max_retained: usize,
    max_buf_cap: usize,
    trim_cap: usize,
    hits: AtomicU64,
    allocs: AtomicU64,
}

impl BufPool {
    pub fn new(max_retained: usize, max_buf_cap: usize, trim_cap: usize) -> Arc<Self> {
        Arc::new(Self {
            free: Mutex::new(Vec::with_capacity(max_retained)),
            max_retained,
            max_buf_cap,
            trim_cap,
            hits: AtomicU64::new(0),
            allocs: AtomicU64::new(0),
        })
    }

    pub fn checkout(self: &Arc<Self>, min_cap: usize) -> PooledBuf {
        let buf = if let Some(mut v) = self.free.lock().pop() {
            self.hits.fetch_add(1, Ordering::Relaxed);
            v.clear();
            if v.capacity() < min_cap {
                v.reserve(min_cap - v.capacity());
            }
            v
        } else {
            self.allocs.fetch_add(1, Ordering::Relaxed);
            Vec::with_capacity(min_cap)
        };
        PooledBuf {
            buf,
            pool: Arc::clone(self),
        }
    }

    pub fn stats(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.allocs.load(Ordering::Relaxed),
        )
    }
}

/// A buffer checked out from [`BufPool`] that automatically returns on drop.
pub struct PooledBuf {
    buf: Vec<u8>,
    pool: Arc<BufPool>,
}

impl PooledBuf {
    pub fn as_vec_mut(&mut self) -> &mut Vec<u8> {
        &mut self.buf
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
}

impl Deref for PooledBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.buf
    }
}

impl DerefMut for PooledBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.buf
    }
}

impl AsRef<[u8]> for PooledBuf {
    fn as_ref(&self) -> &[u8] {
        &self.buf
    }
}

impl AsMut<[u8]> for PooledBuf {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.buf
    }
}

impl Drop for PooledBuf {
    fn drop(&mut self) {
        let mut buf = std::mem::take(&mut self.buf);
        buf.clear();
        if buf.capacity() == 0 {
            return;
        }
        if buf.capacity() > self.pool.max_buf_cap {
            buf.shrink_to(self.pool.trim_cap);
        }
        let mut free = self.pool.free.lock();
        if free.len() < self.pool.max_retained {
            free.push(buf);
        }
    }
}

struct EndpointState {
    /// EWMA of time-to-first-byte (headers) in seconds.
    ewma_ttfb_secs: f64,
    /// EWMA of seconds per MiB for transfer throughput on this endpoint.
    ewma_secs_per_mib: f64,
    samples: u64,
    /// AIMD per-endpoint concurrency limit.
    limit: usize,
    samples_since_bump: u32,
    consecutive_failures: u32,
    throttle_streak: u32,
    cooldowns: u32,
    cooldown_until: Option<Instant>,
    disabled: bool,
    demoted: bool,
    /// Depots for which this endpoint answered 401/403 even with an auth token.
    forbidden_depots: HashSet<u32>,
}

impl EndpointState {
    fn new(per_server: usize) -> Self {
        Self {
            ewma_ttfb_secs: 0.0,
            ewma_secs_per_mib: 0.0,
            samples: 0,
            limit: per_server.max(1),
            samples_since_bump: 0,
            consecutive_failures: 0,
            throttle_streak: 0,
            cooldowns: 0,
            cooldown_until: None,
            disabled: false,
            demoted: false,
            forbidden_depots: HashSet::new(),
        }
    }
}

pub struct Endpoint {
    pub id: usize,
    pub host: String,
    pub vhost: String,
    pub addr: Option<SocketAddr>,
    pub https: bool,
    pool_limit: usize,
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
                build_client(&self.vhost, self.addr, self.pool_limit, self.lancache)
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
    endpoints: RwLock<Vec<Arc<Endpoint>>>,
    active: Mutex<Vec<usize>>,
    standby: Mutex<Vec<usize>>,
    slot_freed: Notify,
    cfg: PoolConfig,
    max_limit: usize,
    proxy: Option<Proxy>,
    lancache: bool,
    tokens: Mutex<HashMap<(u32, String), TokenCell>>,
    hedges: Semaphore,
    buf_pool: Arc<BufPool>,
    baseline_secs_per_mib: AtomicU64,
    baseline_ttfb_secs: AtomicU64,
    completions: AtomicU64,
    last_rotation: Mutex<Instant>,
}

/// A reserved request slot on an endpoint; frees the slot when dropped.
pub struct Slot {
    pool: Arc<CdnPool>,
    pub endpoint: Arc<Endpoint>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.endpoint.inflight.fetch_sub(1, Ordering::AcqRel);
        self.pool.slot_freed.notify_one();
    }
}

/// Which depot a request belongs to (for CDN auth tokens).
#[derive(Clone, Copy, Debug)]
pub struct DepotRef {
    pub app_id: u32,
    pub depot_id: u32,
}

enum Outcome {
    Ok(PooledBuf),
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

fn build_client(
    host: &str,
    addr: Option<SocketAddr>,
    per_server: usize,
    lancache: bool,
) -> Result<reqwest::Client> {
    let mut b = reqwest::Client::builder()
        .user_agent(if lancache {
            "Valve/Steam HTTP Client 1.0".to_string()
        } else {
            user_agent()
        })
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

pub(crate) fn order_resolved_addrs(
    addrs: impl IntoIterator<Item = SocketAddr>,
    prefer_ipv6: bool,
) -> Vec<SocketAddr> {
    let mut seen = HashSet::new();
    let mut deduped = Vec::new();
    for addr in addrs {
        if seen.insert(addr) {
            deduped.push(addr);
        }
    }
    if prefer_ipv6 {
        let mut v6 = Vec::new();
        let mut v4 = Vec::new();
        for addr in deduped {
            if addr.is_ipv6() {
                v6.push(addr);
            } else {
                v4.push(addr);
            }
        }
        v6.extend(v4);
        v6
    } else {
        deduped
    }
}

async fn resolve(host: &str, port: u16, prefer_ipv6: bool) -> Vec<SocketAddr> {
    match tokio::net::lookup_host((host, port)).await {
        Ok(addrs) => order_resolved_addrs(addrs, prefer_ipv6),
        Err(e) => {
            tracing::debug!("DNS lookup for {host} failed: {e}");
            Vec::new()
        }
    }
}

pub(crate) fn is_unreachable_error(err: &Error) -> bool {
    let mut cur: Option<&(dyn StdError + 'static)> = Some(err);
    while let Some(e) = cur {
        if let Some(ioe) = e.downcast_ref::<std::io::Error>()
            && (matches!(
                ioe.kind(),
                std::io::ErrorKind::NetworkUnreachable
                    | std::io::ErrorKind::HostUnreachable
                    | std::io::ErrorKind::AddrNotAvailable
            ) || matches!(ioe.raw_os_error(), Some(10051 | 10065 | 10049)))
        {
            return true;
        }
        cur = e.source();
    }
    false
}

fn is_private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback() || v4.is_private() || v4.is_link_local(),
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || (v6.segments()[0] & 0xfe00) == 0xfc00
                || (v6.segments()[0] & 0xffc0) == 0xfe80
        }
    }
}

/// True if `lancache.steamcontent.com` resolves to a private address (a local Lancache).
pub async fn detect_lancache() -> Option<IpAddr> {
    let addrs = resolve(LANCACHE_HOST, 80, false).await;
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
                    || cfg.only_hosts.iter().any(|h| {
                        h.eq_ignore_ascii_case(&s.host) || h.eq_ignore_ascii_case(&s.vhost)
                    })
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

        // Resolve only enough servers up front to saturate active + warm standby,
        // and resolve remaining hosts lazily in the background.
        let initial_hosts = (cfg.max_servers.max(1) * 2)
            .clamp(8, 20)
            .min(eligible.len());
        let rest_servers = eligible.split_off(initial_hosts);

        let lookups = eligible.iter().map(|s| {
            let port = if lancache_ip.is_some() {
                80
            } else if s.https {
                443
            } else {
                80
            };
            let host = s.vhost.clone();
            let prefer_ipv6 = cfg.prefer_ipv6;
            async move {
                match lancache_ip {
                    Some(ip) => vec![SocketAddr::new(ip, 80)],
                    None => resolve(&host, port, prefer_ipv6).await,
                }
            }
        });
        let resolved: Vec<Vec<SocketAddr>> =
            futures::stream::iter(lookups).buffered(16).collect().await;

        // Interleave IPs across servers so the first N endpoints cover as many hosts as possible.
        let mut per_server: Vec<Vec<(CdnServerInfo, Option<SocketAddr>)>> = Vec::new();
        for (server, addrs) in eligible.into_iter().zip(resolved) {
            if addrs.is_empty() {
                // Let the HTTP client resolve it itself (e.g. resolver differences).
                per_server.push(vec![(server, None)]);
            } else {
                per_server.push(
                    addrs
                        .into_iter()
                        .map(|a| (server.clone(), Some(a)))
                        .collect(),
                );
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
        let per_server_base = cfg.per_server.max(1);
        let max_limit = if cfg.per_server_explicit {
            per_server_base
        } else {
            (per_server_base * 2).min(16)
        };
        let mut endpoints = Vec::with_capacity(ordered.len());
        for (id, (server, addr)) in ordered.into_iter().enumerate() {
            let https = server.https && lancache_ip.is_none();
            endpoints.push(Arc::new(Endpoint {
                id,
                host: server.host.clone(),
                vhost: server.vhost.clone(),
                addr,
                https,
                pool_limit: max_limit,
                lancache: lancache_ip.is_some(),
                client: OnceLock::new(),
                inflight: AtomicUsize::new(0),
                bytes: AtomicU64::new(0),
                requests: AtomicU64::new(0),
                state: Mutex::new(EndpointState::new(per_server_base)),
            }));
        }

        let max_servers = cfg.max_servers.max(1).min(endpoints.len());
        let active: Vec<usize> = (0..max_servers).collect();
        let standby: Vec<usize> = (max_servers..endpoints.len()).collect();
        let hedge_budget = (per_server_base * max_servers / 4).max(2);
        let buf_pool_cap = (max_servers * max_limit).clamp(32, 128);

        let pool = Arc::new(CdnPool {
            steam,
            endpoints: RwLock::new(endpoints),
            active: Mutex::new(active),
            standby: Mutex::new(standby),
            slot_freed: Notify::new(),
            lancache: lancache_ip.is_some(),
            cfg,
            max_limit,
            proxy,
            tokens: Mutex::new(HashMap::new()),
            hedges: Semaphore::new(hedge_budget),
            buf_pool: BufPool::new(buf_pool_cap, 4 * 1024 * 1024, 2 * 1024 * 1024),
            baseline_secs_per_mib: AtomicU64::new(0.5_f64.to_bits()),
            baseline_ttfb_secs: AtomicU64::new(0.05_f64.to_bits()),
            completions: AtomicU64::new(0),
            last_rotation: Mutex::new(Instant::now()),
        });

        if !rest_servers.is_empty() {
            let weak: Weak<CdnPool> = Arc::downgrade(&pool);
            let prefer_ipv6 = pool.cfg.prefer_ipv6;
            tokio::spawn(async move {
                let lookups = rest_servers.into_iter().map(|s| async move {
                    let port = if lancache_ip.is_some() {
                        80
                    } else if s.https {
                        443
                    } else {
                        80
                    };
                    let addrs = match lancache_ip {
                        Some(ip) => vec![SocketAddr::new(ip, 80)],
                        None => resolve(&s.vhost, port, prefer_ipv6).await,
                    };
                    (s, addrs)
                });
                let mut stream = futures::stream::iter(lookups).buffered(8);
                while let Some((server, addrs)) = stream.next().await {
                    let Some(pool) = weak.upgrade() else {
                        break;
                    };
                    let https = server.https && lancache_ip.is_none();
                    let items: Vec<Option<SocketAddr>> = if addrs.is_empty() {
                        vec![None]
                    } else {
                        addrs.into_iter().map(Some).collect()
                    };
                    let mut new_ids = Vec::with_capacity(items.len());
                    {
                        let mut eps = pool.endpoints.write();
                        for addr in items {
                            let id = eps.len();
                            eps.push(Arc::new(Endpoint {
                                id,
                                host: server.host.clone(),
                                vhost: server.vhost.clone(),
                                addr,
                                https,
                                pool_limit: max_limit,
                                lancache: lancache_ip.is_some(),
                                client: OnceLock::new(),
                                inflight: AtomicUsize::new(0),
                                bytes: AtomicU64::new(0),
                                requests: AtomicU64::new(0),
                                state: Mutex::new(EndpointState::new(per_server_base)),
                            }));
                            new_ids.push(id);
                        }
                    }
                    {
                        pool.standby.lock().extend(new_ids);
                    }
                    pool.promote_standby();
                }
            });
        }

        Ok(pool)
    }

    pub fn endpoints(&self) -> Vec<Arc<Endpoint>> {
        self.endpoints.read().clone()
    }

    fn endpoint(&self, id: usize) -> Arc<Endpoint> {
        self.endpoints.read()[id].clone()
    }

    pub fn buf_pool_stats(&self) -> (u64, u64) {
        self.buf_pool.stats()
    }

    pub fn active_endpoints(&self) -> Vec<Arc<Endpoint>> {
        let eps = self.endpoints.read();
        self.active.lock().iter().map(|&i| eps[i].clone()).collect()
    }

    /// Total request capacity of the active endpoints.
    pub fn capacity(&self) -> usize {
        let eps = self.endpoints.read();
        let active = self.active.lock();
        active.iter().map(|&i| eps[i].state.lock().limit).sum()
    }

    fn baseline_secs_per_mib(&self) -> f64 {
        f64::from_bits(self.baseline_secs_per_mib.load(Ordering::Relaxed))
    }

    fn baseline_ttfb_secs(&self) -> f64 {
        f64::from_bits(self.baseline_ttfb_secs.load(Ordering::Relaxed))
    }

    fn recompute_baselines(&self) {
        let mut mib_samples = Vec::new();
        let mut ttfb_samples = Vec::new();
        {
            let eps = self.endpoints.read();
            let active = self.active.lock();
            mib_samples.reserve(active.len());
            ttfb_samples.reserve(active.len());
            for &i in &*active {
                let s = eps[i].state.lock();
                if s.samples > 0 {
                    mib_samples.push(s.ewma_secs_per_mib);
                    ttfb_samples.push(s.ewma_ttfb_secs);
                }
            }
        }
        if !mib_samples.is_empty() {
            mib_samples.sort_by(|a, b| a.total_cmp(b));
            ttfb_samples.sort_by(|a, b| a.total_cmp(b));
            self.baseline_secs_per_mib.store(
                mib_samples[mib_samples.len() / 2].to_bits(),
                Ordering::Relaxed,
            );
            self.baseline_ttfb_secs.store(
                ttfb_samples[ttfb_samples.len() / 2].to_bits(),
                Ordering::Relaxed,
            );
        }
    }

    /// Pick the endpoint with the lowest expected completion time and reserve a slot on it.
    fn try_pick(
        self: &Arc<Self>,
        exclude: &[usize],
        depot_id: u32,
        expected_len: Option<u64>,
    ) -> Option<Slot> {
        let now = Instant::now();
        let baseline_mib = self.baseline_secs_per_mib();
        let baseline_ttfb = self.baseline_ttfb_secs();
        let size_mib = expected_len.unwrap_or(1 << 20).max(64 * 1024) as f64 / REFERENCE_SIZE;

        let picked = {
            let eps = self.endpoints.read();
            let active = self.active.lock();
            let mut best: Option<(f64, &Arc<Endpoint>, usize)> = None;
            for &i in &*active {
                if exclude.contains(&i) {
                    continue;
                }
                let ep = &eps[i];
                let (score, limit) = {
                    let s = ep.state.lock();
                    if s.disabled || s.forbidden_depots.contains(&depot_id) {
                        continue;
                    }
                    if s.cooldown_until.is_some_and(|t| t > now) {
                        continue;
                    }
                    let inflight = ep.inflight.load(Ordering::Acquire);
                    if inflight >= s.limit {
                        continue;
                    }
                    // Unmeasured endpoints look slightly better than average so they get explored.
                    let (ttfb, speed) = if s.samples == 0 {
                        (baseline_ttfb * 0.8, baseline_mib * 0.8)
                    } else {
                        (s.ewma_ttfb_secs, s.ewma_secs_per_mib)
                    };
                    let score = (ttfb + speed * size_mib) * (inflight + 1) as f64;
                    (score, s.limit)
                };
                if best.is_none_or(|(b, _, _)| score < b) {
                    best = Some((score, ep, limit));
                }
            }
            best.map(|(_, ep, limit)| (ep.clone(), limit))
        };

        let (ep, limit) = picked?;
        // Reserve; another task may have raced us to the last slot.
        let prev = ep.inflight.fetch_add(1, Ordering::AcqRel);
        if prev >= limit {
            ep.inflight.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(Slot {
            pool: self.clone(),
            endpoint: ep,
        })
    }

    /// Whether any active endpoint could serve `depot_id`, ignoring `exclude`.
    fn has_candidates(&self, exclude: &[usize], depot_id: u32) -> bool {
        let eps = self.endpoints.read();
        self.active.lock().iter().any(|&i| {
            if exclude.contains(&i) {
                return false;
            }
            let s = eps[i].state.lock();
            !s.disabled && !s.forbidden_depots.contains(&depot_id)
        })
    }

    /// Wait for a free slot. Returns `None` when no endpoint outside `exclude` can serve the depot.
    pub async fn acquire(
        self: &Arc<Self>,
        exclude: &[usize],
        depot_id: u32,
        expected_len: Option<u64>,
    ) -> Option<Slot> {
        let wait = if exclude.is_empty() {
            Duration::from_millis(250)
        } else {
            Duration::from_millis(100)
        };
        loop {
            let notified = self.slot_freed.notified();
            if let Some(slot) = self.try_pick(exclude, depot_id, expected_len) {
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
            let _ = tokio::time::timeout(wait, notified).await;
        }
    }

    fn promote_standby(&self) {
        let promoted = {
            let eps = self.endpoints.read();
            let mut active = self.active.lock();
            let mut standby = self.standby.lock();
            active.retain(|&i| !eps[i].state.lock().disabled);
            let mut any = false;
            while active.len() < self.cfg.max_servers.max(1) {
                let Some(pos) = standby.iter().position(|&i| !eps[i].state.lock().disabled) else {
                    break;
                };
                let next = standby.remove(pos);
                tracing::debug!("activating standby CDN endpoint {}", eps[next].label());
                active.push(next);
                any = true;
            }
            any
        };
        if promoted {
            self.slot_freed.notify_waiters();
        }
    }

    fn maybe_rotate_slow(&self) {
        {
            let mut last = self.last_rotation.lock();
            if last.elapsed() < Duration::from_secs(4) {
                return;
            }
            *last = Instant::now();
        }

        let rotated = {
            let eps = self.endpoints.read();
            let mut active = self.active.lock();
            let mut standby = self.standby.lock();

            let Some(standby_pos) = standby.iter().position(|&i| {
                let s = eps[i].state.lock();
                !s.disabled && s.samples == 0 && s.cooldown_until.is_none()
            }) else {
                return;
            };

            let mut measured: Vec<f64> = Vec::with_capacity(active.len());
            let mut slowest: Option<(usize, f64)> = None;
            for (pos, &id) in active.iter().enumerate() {
                let s = eps[id].state.lock();
                if s.samples >= 4 {
                    measured.push(s.ewma_secs_per_mib);
                    if s.samples >= 6
                        && !s.demoted
                        && slowest.is_none_or(|(_, max_s)| s.ewma_secs_per_mib > max_s)
                    {
                        slowest = Some((pos, s.ewma_secs_per_mib));
                    }
                }
            }
            if measured.len() < 4 {
                return;
            }
            measured.sort_by(|a, b| a.total_cmp(b));
            let median = measured[measured.len() / 2];

            let Some((slow_pos, slow_speed)) = slowest else {
                return;
            };
            if slow_speed <= median * 3.0 || slow_speed <= 0.5 {
                return;
            }

            let slow_id = active.remove(slow_pos);
            eps[slow_id].state.lock().demoted = true;
            let next_id = standby.remove(standby_pos);
            standby.push(slow_id);
            active.push(next_id);
            tracing::debug!(
                "rotating slow CDN endpoint {} ({slow_speed:.2}s/MiB vs median {median:.2}s/MiB) -> {}",
                eps[slow_id].label(),
                eps[next_id].label()
            );
            true
        };

        if rotated {
            self.slot_freed.notify_waiters();
        }
    }

    fn record_success(&self, ep: &Endpoint, size: usize, ttfb: Duration, elapsed: Duration) {
        ep.bytes.fetch_add(size as u64, Ordering::Relaxed);
        ep.requests.fetch_add(1, Ordering::Relaxed);
        let baseline = self.baseline_secs_per_mib();
        let total_secs = elapsed.as_secs_f64().max(0.000_1);
        let ttfb_secs = ttfb.as_secs_f64();
        let body_secs = elapsed.saturating_sub(ttfb).as_secs_f64().max(0.000_1);
        let bw_secs = if size >= 256 * 1024 {
            body_secs.max(total_secs * 0.3)
        } else {
            total_secs
        };
        let norm = bw_secs * REFERENCE_SIZE / (size.max(16 * 1024) as f64);
        let alpha_bw = if size >= 64 * 1024 {
            EWMA_ALPHA
        } else {
            0.05 * (size as f64 / 65_536.0)
        };
        let inflight = ep.inflight.load(Ordering::Relaxed);

        {
            let mut s = ep.state.lock();
            if s.samples == 0 {
                s.ewma_ttfb_secs = ttfb_secs;
                s.ewma_secs_per_mib = if size >= 64 * 1024 {
                    norm
                } else {
                    baseline.min(norm).max(0.05)
                };
            } else {
                s.ewma_ttfb_secs = s.ewma_ttfb_secs * (1.0 - EWMA_ALPHA) + ttfb_secs * EWMA_ALPHA;
                s.ewma_secs_per_mib = s.ewma_secs_per_mib * (1.0 - alpha_bw) + norm * alpha_bw;
            }
            s.samples += 1;
            s.consecutive_failures = 0;
            s.throttle_streak = 0;
            s.cooldowns = 0;
            if s.limit < self.max_limit
                && s.ewma_secs_per_mib <= baseline * 1.15
                && inflight + 1 >= s.limit
            {
                s.samples_since_bump += 1;
                if s.samples_since_bump >= 8 {
                    s.limit += 1;
                    s.samples_since_bump = 0;
                }
            } else {
                s.samples_since_bump = 0;
            }
        }

        let n = self.completions.fetch_add(1, Ordering::Relaxed) + 1;
        if n <= 8 || n.is_multiple_of(16) {
            self.recompute_baselines();
        }
        self.maybe_rotate_slow();
    }

    fn record_failure(&self, ep: &Endpoint, err: &str, unreachable: bool) {
        let disable = {
            let mut s = ep.state.lock();
            s.limit = s.limit.saturating_sub(1).max(1);
            s.samples_since_bump = 0;
            s.consecutive_failures += 1;
            // Penalise the speed estimate so the scheduler backs off right away.
            s.ewma_secs_per_mib = (s.ewma_secs_per_mib.max(0.5)) * 2.0;
            s.samples = s.samples.max(1);
            if unreachable {
                s.disabled = true;
            } else if s.consecutive_failures >= 3 {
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
            eprintln!(
                "Disabling CDN endpoint {} after failure ({err})",
                ep.label()
            );
            self.promote_standby();
        }
    }

    fn record_throttled(&self, ep: &Endpoint) {
        let mut s = ep.state.lock();
        s.limit = (s.limit / 2).max(1);
        s.samples_since_bump = 0;
        s.throttle_streak = s.throttle_streak.saturating_add(1);
        let secs = (5u64 << s.throttle_streak.min(4)).min(60);
        s.cooldown_until = Some(Instant::now() + Duration::from_secs(secs));
        s.ewma_secs_per_mib = s.ewma_secs_per_mib.max(0.5) * 1.5;
        tracing::debug!(
            "throttled {}; cooling down for {secs}s (limit={})",
            ep.label(),
            s.limit
        );
    }

    /// The penalty applied when a chunk from this endpoint fails verification.
    pub fn report_corrupt(&self, endpoint_id: usize) {
        let ep = self.endpoints.read().get(endpoint_id).cloned();
        if let Some(ep) = ep {
            self.record_failure(&ep, "corrupt chunk", false);
        }
    }

    async fn auth_token(&self, depot: DepotRef, host: &str, refresh: bool) -> Option<String> {
        let key = (depot.depot_id, host.to_string());
        let cell = {
            let mut tokens = self.tokens.lock();
            if refresh {
                tokens.remove(&key);
            }
            tokens
                .entry(key)
                .or_insert_with(|| Arc::new(OnceCell::new()))
                .clone()
        };
        cell.get_or_init(|| async {
            match self
                .steam
                .cdn_auth_token(depot.app_id, depot.depot_id, host)
                .await
            {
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
                format!(
                    "{scheme}://{}/{}{query}",
                    p.vhost,
                    rewritten.trim_start_matches('/')
                )
            }
            _ => format!("{scheme}://{}/{path}{query}", ep.vhost),
        }
    }

    async fn get_once(
        &self,
        ep: &Endpoint,
        path: &str,
        token: Option<&str>,
        expected_len: Option<u64>,
    ) -> (Duration, Outcome) {
        let client = match ep.client() {
            Ok(c) => c,
            Err(e) => return (Duration::ZERO, Outcome::Failed(e)),
        };
        let url = self.url(ep, path, token);
        let send_start = Instant::now();
        let req = client.get(&url);
        let resp = match tokio::time::timeout(REQUEST_TIMEOUT, req.send()).await {
            Err(_) => {
                return (
                    send_start.elapsed(),
                    Outcome::Failed(Error::Timeout(format!("{} did not respond", ep.label()))),
                );
            }
            Ok(Err(e)) => return (send_start.elapsed(), Outcome::Failed(Error::Http(e))),
            Ok(Ok(r)) => r,
        };
        let ttfb = send_start.elapsed();
        let status = resp.status().as_u16();
        match status {
            200..=299 => {}
            404 => return (ttfb, Outcome::NotFound),
            401 | 403 => return (ttfb, Outcome::Forbidden(status)),
            _ => {
                return (
                    ttfb,
                    Outcome::Failed(Error::HttpStatus {
                        status,
                        host: ep.label(),
                    }),
                );
            }
        }

        let content_len = resp.content_length();
        if let (Some(cl), Some(exp)) = (content_len, expected_len)
            && exp > 0
            && cl != exp
        {
            return (
                ttfb,
                Outcome::Failed(Error::Corrupt(format!(
                    "Content-Length mismatch from {} (was {cl}, should be {exp})",
                    ep.label()
                ))),
            );
        }
        let cap = content_len
            .or(expected_len)
            .unwrap_or(64 * 1024)
            .min(16 * 1024 * 1024) as usize;
        let mut pooled = self.buf_pool.checkout(cap);
        let body = async {
            let mut resp = resp;
            let buf = pooled.as_vec_mut();
            while let Some(part) = resp.chunk().await? {
                buf.extend_from_slice(&part);
            }
            Ok::<_, reqwest::Error>(())
        };
        match tokio::time::timeout(BODY_TIMEOUT, body).await {
            Err(_) => {
                return (
                    ttfb,
                    Outcome::Failed(Error::Timeout(format!("body from {}", ep.label()))),
                );
            }
            Ok(Err(e)) => return (ttfb, Outcome::Failed(Error::Http(e))),
            Ok(Ok(())) => {}
        }
        if let Some(cl) = content_len
            && pooled.len() as u64 != cl
        {
            return (
                ttfb,
                Outcome::Failed(Error::Corrupt(format!(
                    "length mismatch from {} (got {}, expected {cl})",
                    ep.label(),
                    pooled.len()
                ))),
            );
        }
        (ttfb, Outcome::Ok(pooled))
    }

    /// One request on a reserved slot, including the 403 → auth token → retry dance.
    async fn fetch_on(
        self: &Arc<Self>,
        slot: Slot,
        depot: DepotRef,
        path: &str,
        expected_len: Option<u64>,
    ) -> (usize, Result<PooledBuf, Outcome>) {
        let ep = slot.endpoint.clone();
        let mut token = self.cached_token(depot, &ep.host);
        let mut tried_token = false;
        loop {
            let start = Instant::now();
            let (ttfb, outcome) = self
                .get_once(&ep, path, token.as_deref(), expected_len)
                .await;
            match outcome {
                Outcome::Ok(data) => {
                    self.record_success(&ep, data.len(), ttfb, start.elapsed());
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

    fn hedge_delay(&self, expected_len: Option<u64>, tail_mode: bool) -> Duration {
        let size = expected_len.unwrap_or(1 << 20).max(64 * 1024) as f64;
        let typical =
            self.baseline_ttfb_secs() + self.baseline_secs_per_mib() * size / REFERENCE_SIZE;
        if tail_mode {
            Duration::from_secs_f64((typical * 1.5).clamp(0.15, 3.0))
        } else {
            Duration::from_secs_f64((typical * 3.0).clamp(0.4, 15.0))
        }
    }

    /// Download `path` with retries across endpoints. Returns the pooled buffer and endpoint id.
    pub async fn download(
        self: &Arc<Self>,
        depot: DepotRef,
        path: &str,
        expected_len: Option<u64>,
        exclude: Vec<usize>,
    ) -> Result<(PooledBuf, usize)> {
        self.download_chunk(depot, path, expected_len, exclude, false)
            .await
    }

    /// Download `path` with retries across endpoints, allowing shorter hedge delays near the tail.
    pub async fn download_chunk(
        self: &Arc<Self>,
        depot: DepotRef,
        path: &str,
        expected_len: Option<u64>,
        mut exclude: Vec<usize>,
        tail_mode: bool,
    ) -> Result<(PooledBuf, usize)> {
        let mut last_err: Option<Error> = None;
        let mut not_found = 0usize;
        let mut cycles = 0usize;
        for attempt in 0..MAX_ATTEMPTS {
            let Some(slot) = self.acquire(&exclude, depot.depot_id, expected_len).await else {
                if !exclude.is_empty() && attempt + 1 < MAX_ATTEMPTS {
                    // Every endpoint was tried; give them all another chance after backing off.
                    exclude.clear();
                    cycles += 1;
                    let delay =
                        jittered_backoff(cycles, Duration::from_secs(1), Duration::from_secs(30));
                    tracing::debug!(
                        "all CDN endpoints tried for {path}; backing off {delay:?} before retry cycle {cycles}"
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                break;
            };

            let primary_id = slot.endpoint.id;
            let started = Instant::now();
            let primary = Box::pin(self.fetch_on(slot, depot, path, expected_len));
            let result = if self.cfg.hedge {
                let delay = Box::pin(tokio::time::sleep(
                    self.hedge_delay(expected_len, tail_mode),
                ));
                match select(primary, delay).await {
                    Either::Left((r, _)) => r,
                    Either::Right(((), primary)) => {
                        let hedge = Hedge {
                            primary_id,
                            started,
                            depot,
                            path,
                            expected_len,
                        };
                        self.hedge(primary, hedge, &exclude).await
                    }
                }
            } else {
                primary.await
            };

            let (ep_id, outcome) = result;
            let ep = self.endpoint(ep_id);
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
            Outcome::Failed(e) if matches!(e.http_status(), Some(429 | 503)) => {
                self.record_throttled(ep)
            }
            Outcome::Failed(e) => self.record_failure(ep, &e.to_string(), is_unreachable_error(e)),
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
    async fn hedge<F>(
        self: &Arc<Self>,
        primary: F,
        h: Hedge<'_>,
        exclude: &[usize],
    ) -> (usize, Result<PooledBuf, Outcome>)
    where
        F: std::future::Future<Output = (usize, Result<PooledBuf, Outcome>)> + Unpin,
    {
        let Ok(_permit) = self.hedges.try_acquire() else {
            return primary.await;
        };
        let mut avoid = exclude.to_vec();
        avoid.push(h.primary_id);
        let Some(slot) = self.try_pick(&avoid, h.depot.depot_id, h.expected_len) else {
            return primary.await;
        };
        tracing::trace!(
            "hedging {} away from {}",
            h.path,
            self.endpoint(h.primary_id).label()
        );
        let secondary = Box::pin(self.fetch_on(slot, h.depot, h.path, h.expected_len));
        let (first, rest) = match select(primary, secondary).await {
            Either::Left((r, other)) => (r, Either::Left(other)),
            Either::Right((r, other)) => {
                // The secondary finished first; the primary is cancelled if it succeeded.
                if r.1.is_ok() {
                    self.record_slow(
                        &self.endpoint(h.primary_id),
                        h.expected_len,
                        h.started.elapsed(),
                    );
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
                self.penalize(&self.endpoint(first.0), e, h.depot.depot_id);
            }
            return second;
        }
        // Both failed: the caller penalises the one it gets back.
        if let Err(e) = &second.1 {
            self.penalize(&self.endpoint(second.0), e, h.depot.depot_id);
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
                assert!(
                    d >= min - 1e-9 && d <= upper + 1e-9,
                    "attempt {attempt}: {d} not in [{min}, {upper}]"
                );
            }
        }
    }

    #[test]
    fn order_resolved_addrs_preserves_os_order_or_prefers_ipv6() {
        let v4a: SocketAddr = "1.1.1.1:443".parse().unwrap();
        let v4b: SocketAddr = "2.2.2.2:443".parse().unwrap();
        let v6a: SocketAddr = "[2001:db8::2]:443".parse().unwrap();
        let v6b: SocketAddr = "[2001:db8::1]:443".parse().unwrap();

        let input = vec![v4a, v6a, v4a, v4b, v6b, v6a];
        assert_eq!(
            order_resolved_addrs(input.clone(), false),
            vec![v4a, v6a, v4b, v6b]
        );
        assert_eq!(order_resolved_addrs(input, true), vec![v6a, v6b, v4a, v4b]);
    }

    #[test]
    fn buf_pool_reuses_and_trims() {
        let pool = BufPool::new(2, 4096, 1024);
        {
            let mut b1 = pool.checkout(512);
            b1.as_vec_mut().extend_from_slice(&[7u8; 5000]);
            assert!(b1.as_vec_mut().capacity() > 4096);
        }
        assert_eq!(pool.stats(), (0, 1));
        let b2 = pool.checkout(512);
        assert_eq!(pool.stats(), (1, 1));
        assert_eq!(b2.len(), 0);
        assert!(b2.buf.capacity() <= 4096);
    }

    #[test]
    fn unreachable_error_detection() {
        let net = Error::Io(std::io::Error::from(std::io::ErrorKind::NetworkUnreachable));
        assert!(is_unreachable_error(&net));
        let host = Error::Io(std::io::Error::from(std::io::ErrorKind::HostUnreachable));
        assert!(is_unreachable_error(&host));
        let other = Error::Io(std::io::Error::from(std::io::ErrorKind::TimedOut));
        assert!(!is_unreachable_error(&other));
    }

    #[test]
    fn aimd_state_scales_and_backs_off() {
        let mut s = EndpointState::new(6);
        assert_eq!(s.limit, 6);
        s.limit = (s.limit / 2).max(1);
        assert_eq!(s.limit, 3);
        s.limit = s.limit.saturating_sub(1).max(1);
        assert_eq!(s.limit, 2);
        s.limit = (s.limit / 2).max(1);
        s.limit = (s.limit / 2).max(1);
        assert_eq!(s.limit, 1);
    }
}
