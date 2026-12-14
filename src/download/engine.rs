//! The chunk pipeline: deduplicated chunk jobs are fetched through the multi-endpoint
//! [`CdnPool`], decrypted/decompressed/verified on a rayon pool and written with
//! positional writes straight into the pre-allocated target files.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures::StreamExt;
use indicatif::{ProgressBar, ProgressDrawTarget, ProgressStyle};
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::cdn::{CdnPool, DepotRef};
use crate::depot::chunk::process_chunk_into;
use crate::depot::crypto::DepotKey;
use crate::depot::manifest::{ChunkData, ChunkId};
use crate::error::{Error, Result};
use crate::ui::format_bytes;

pub struct FileTask {
    pub path: PathBuf,
    pub display: String,
    pub chunks: Vec<ChunkData>,
}

pub struct DepotTask {
    pub depot: DepotRef,
    pub key: DepotKey,
    pub files: Vec<FileTask>,
}

#[derive(Clone)]
pub struct EngineConfig {
    pub max_downloads: usize,
    pub cpu_threads: usize,
    pub verbose: bool,
    pub progress: bool,
}

#[derive(Default, Clone, Copy, Debug)]
pub struct DepotStats {
    pub compressed: u64,
    pub uncompressed: u64,
}

struct FileSlot {
    path: PathBuf,
    display: String,
    remaining: AtomicUsize,
    handle: Mutex<Option<Arc<File>>>,
}

impl FileSlot {
    fn handle(&self) -> std::io::Result<Arc<File>> {
        let mut h = self.handle.lock();
        if let Some(f) = h.as_ref() {
            return Ok(f.clone());
        }
        let f = Arc::new(OpenOptions::new().write(true).open(&self.path)?);
        *h = Some(f.clone());
        Ok(f)
    }

    fn write_at(&self, data: &[u8], offset: u64) -> Result<()> {
        let f = self.handle()?;
        write_all_at(&f, data, offset).map_err(|e| {
            Error::Io(std::io::Error::new(
                e.kind(),
                format!("writing {}: {e}", self.path.display()),
            ))
        })
    }

    /// Returns true when this was the file's last outstanding chunk.
    fn finish_one(&self) -> bool {
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.handle.lock().take();
            true
        } else {
            false
        }
    }
}

#[cfg(unix)]
fn write_all_at(f: &File, data: &[u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    f.write_all_at(data, offset)
}

#[cfg(windows)]
fn write_all_at(f: &File, mut data: &[u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !data.is_empty() {
        let n = f.seek_write(data, offset)?;
        if n == 0 {
            return Err(std::io::ErrorKind::WriteZero.into());
        }
        data = &data[n..];
        offset += n as u64;
    }
    Ok(())
}

struct Job {
    depot_index: usize,
    chunk: ChunkData,
    targets: Vec<(Arc<FileSlot>, u64)>,
}

struct Ctx {
    pool: Arc<CdnPool>,
    cpu: rayon::ThreadPool,
    depots: Vec<(DepotRef, DepotKey)>,
    stats: Vec<(AtomicU64, AtomicU64)>,
    net_bytes: AtomicU64,
    written: AtomicU64,
    cancel: Arc<AtomicBool>,
    bar: ProgressBar,
    verbose: bool,
}

const MAX_RETAINED_CHUNK_OUT: usize = 4 * 1024 * 1024;
const TRIMMED_CHUNK_OUT: usize = 1024 * 1024;

thread_local! {
    static CHUNK_OUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

async fn on_cpu<T: Send + 'static>(pool: &rayon::ThreadPool, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = oneshot::channel();
    pool.spawn(move || {
        let _ = tx.send(f());
    });
    rx.await.expect("chunk worker panicked")
}

/// Download every chunk in `depots`, deduplicating identical chunks within a depot.
pub async fn run(pool: Arc<CdnPool>, depots: Vec<DepotTask>, cfg: EngineConfig, cancel: Arc<AtomicBool>) -> Result<Vec<DepotStats>> {
    let cpu = rayon::ThreadPoolBuilder::new()
        .num_threads(cfg.cpu_threads.max(1))
        .thread_name(|i| format!("chunk-worker-{i}"))
        .build()
        .map_err(|e| Error::other(format!("failed to start worker threads: {e}")))?;
    run_with_pool(pool, depots, cfg, cpu, cancel).await
}

/// Download every chunk in `depots` using an existing rayon `cpu` pool.
pub(crate) async fn run_with_pool(
    pool: Arc<CdnPool>,
    depots: Vec<DepotTask>,
    cfg: EngineConfig,
    cpu: rayon::ThreadPool,
    cancel: Arc<AtomicBool>,
) -> Result<Vec<DepotStats>> {
    let mut jobs: Vec<Job> = Vec::new();
    let mut index: HashMap<(usize, ChunkId), usize> = HashMap::new();
    let mut total: u64 = 0;
    let mut depot_refs = Vec::with_capacity(depots.len());

    for (di, depot) in depots.into_iter().enumerate() {
        depot_refs.push((depot.depot, depot.key));
        for file in depot.files {
            if file.chunks.is_empty() {
                continue;
            }
            let slot = Arc::new(FileSlot {
                path: file.path,
                display: file.display,
                remaining: AtomicUsize::new(file.chunks.len()),
                handle: Mutex::new(None),
            });
            let mut chunks = file.chunks;
            chunks.sort_by_key(|c| c.offset);
            for chunk in chunks {
                total += chunk.uncompressed_len as u64;
                let offset = chunk.offset;
                match index.get(&(di, chunk.id)) {
                    Some(&j) => jobs[j].targets.push((slot.clone(), offset)),
                    None => {
                        index.insert((di, chunk.id), jobs.len());
                        jobs.push(Job {
                            depot_index: di,
                            chunk,
                            targets: vec![(slot.clone(), offset)],
                        });
                    }
                }
            }
        }
    }
    drop(index);

    let n_depots = depot_refs.len();
    if jobs.is_empty() {
        return Ok(vec![DepotStats::default(); n_depots]);
    }

    let bar = if cfg.progress {
        let bar = ProgressBar::with_draw_target(Some(total), ProgressDrawTarget::stderr_with_hz(4));
        bar.set_style(
            ProgressStyle::with_template(
                "{spinner:.green} [{elapsed_precise}] [{wide_bar:.cyan/blue}] {bytes}/{total_bytes} ({bytes_per_sec}, {eta}) {msg}",
            )
            .unwrap()
            .progress_chars("=> "),
        );
        bar
    } else {
        ProgressBar::hidden()
    };

    let unique = jobs.len();
    let ctx = Arc::new(Ctx {
        pool: pool.clone(),
        cpu,
        depots: depot_refs,
        stats: (0..n_depots).map(|_| (AtomicU64::new(0), AtomicU64::new(0))).collect(),
        net_bytes: AtomicU64::new(0),
        written: AtomicU64::new(0),
        cancel: cancel.clone(),
        bar: bar.clone(),
        verbose: cfg.verbose,
    });

    let concurrency = cfg.max_downloads.max(1);
    println!(
        "Downloading {} in {unique} unique chunks over {} CDN endpoints ({} concurrent requests)",
        format_bytes(total),
        pool.active_endpoints().len(),
        concurrency.min(pool.capacity().max(1)),
    );

    let reporter = spawn_reporter(ctx.clone(), cfg.progress, total);
    let started = Instant::now();

    let mut results = futures::stream::iter(jobs)
        .map(|job| {
            let ctx = ctx.clone();
            async move { run_job(&ctx, job).await }
        })
        .buffer_unordered(concurrency);

    let mut failure = None;
    while let Some(r) = results.next().await {
        if let Err(e) = r {
            cancel.store(true, Ordering::SeqCst);
            failure = Some(e);
            break;
        }
        if cancel.load(Ordering::SeqCst) {
            failure = Some(Error::Cancelled);
            break;
        }
    }
    drop(results);
    reporter.abort();
    bar.finish_and_clear();

    if let Some(e) = failure {
        return Err(e);
    }

    let elapsed = started.elapsed().as_secs_f64().max(0.001);
    let net = ctx.net_bytes.load(Ordering::Relaxed);
    println!(
        "Downloaded {} ({} written) in {:.1}s, average {}/s",
        format_bytes(net),
        format_bytes(ctx.written.load(Ordering::Relaxed)),
        elapsed,
        format_bytes((net as f64 / elapsed) as u64)
    );
    print_endpoint_summary(&pool);

    Ok(ctx
        .stats
        .iter()
        .map(|(c, u)| DepotStats {
            compressed: c.load(Ordering::Relaxed),
            uncompressed: u.load(Ordering::Relaxed),
        })
        .collect())
}

fn print_endpoint_summary(pool: &CdnPool) {
    let mut used: Vec<_> = pool
        .endpoints()
        .iter()
        .filter(|e| e.requests.load(Ordering::Relaxed) > 0)
        .collect();
    if used.len() <= 1 {
        return;
    }
    used.sort_by_key(|e| std::cmp::Reverse(e.bytes.load(Ordering::Relaxed)));
    println!("CDN endpoints used:");
    for e in used {
        println!(
            "  {:>12}  {:>6} req  {}",
            format_bytes(e.bytes.load(Ordering::Relaxed)),
            e.requests.load(Ordering::Relaxed),
            e.label()
        );
    }
}

fn spawn_reporter(ctx: Arc<Ctx>, progress: bool, total: u64) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut last_net = 0u64;
        let mut last = Instant::now();
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        let mut since_print = 0u32;
        loop {
            ticker.tick().await;
            let net = ctx.net_bytes.load(Ordering::Relaxed);
            let now = Instant::now();
            let rate = (net - last_net) as f64 / now.duration_since(last).as_secs_f64().max(0.001);
            last_net = net;
            last = now;
            let busy = ctx
                .pool
                .active_endpoints()
                .iter()
                .filter(|e| e.requests.load(Ordering::Relaxed) > 0)
                .count();
            let msg = format!("net {}/s via {busy} nodes", format_bytes(rate as u64));
            if progress {
                ctx.bar.set_message(msg);
            } else {
                since_print += 1;
                if since_print >= 5 {
                    since_print = 0;
                    let written = ctx.written.load(Ordering::Relaxed);
                    println!(
                        "{:6.2}% {} / {} ({msg})",
                        written as f64 * 100.0 / total.max(1) as f64,
                        format_bytes(written),
                        format_bytes(total)
                    );
                }
            }
        }
    })
}

async fn run_job(ctx: &Arc<Ctx>, job: Job) -> Result<()> {
    let (depot, key) = ctx.depots[job.depot_index];
    let chunk_hex = job.chunk.id.to_hex();
    let path = format!("depot/{}/chunk/{}", depot.depot_id, chunk_hex);
    let expected = (job.chunk.compressed_len > 0).then_some(job.chunk.compressed_len as u64);
    let targets = Arc::new(job.targets);
    let mut exclude = Vec::new();
    let mut last_err = None;

    for _ in 0..4 {
        if ctx.cancel.load(Ordering::SeqCst) {
            return Err(Error::Cancelled);
        }
        let (mut data, endpoint) = ctx.pool.download(depot, &path, expected, exclude.clone()).await.map_err(|e| {
            Error::other(format!(
                "Failed to find any server with chunk {chunk_hex} for depot {}: {e}",
                depot.depot_id
            ))
        })?;
        let compressed = data.len() as u64;
        ctx.net_bytes.fetch_add(compressed, Ordering::Relaxed);

        let chunk = job.chunk.clone();
        let t = targets.clone();
        let res = on_cpu(&ctx.cpu, move || -> Result<u64> {
            CHUNK_OUT.with(|cell| {
                let mut out = cell.borrow_mut();
                let res = (|| -> Result<u64> {
                    process_chunk_into(&mut data, &key, chunk.uncompressed_len, chunk.checksum, &mut out)?;
                    drop(data);
                    for (slot, offset) in t.iter() {
                        slot.write_at(&out, *offset)?;
                    }
                    Ok(out.len() as u64 * t.len() as u64)
                })();
                out.clear();
                if out.capacity() > MAX_RETAINED_CHUNK_OUT {
                    out.shrink_to(TRIMMED_CHUNK_OUT);
                }
                res
            })
        })
        .await;

        match res {
            Ok(written) => {
                let (c, u) = &ctx.stats[job.depot_index];
                c.fetch_add(compressed, Ordering::Relaxed);
                u.fetch_add(written, Ordering::Relaxed);
                ctx.written.fetch_add(written, Ordering::Relaxed);
                ctx.bar.inc(written);
                for (slot, _) in targets.iter() {
                    if slot.finish_one() && ctx.verbose {
                        ctx.bar.println(format!("Finished {}", slot.display));
                    }
                }
                return Ok(());
            }
            Err(Error::Corrupt(msg)) => {
                tracing::warn!("chunk {chunk_hex} from endpoint #{endpoint} failed verification: {msg}");
                ctx.pool.report_corrupt(endpoint);
                exclude.push(endpoint);
                last_err = Some(Error::Corrupt(msg));
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err.unwrap_or_else(|| Error::Corrupt(format!("chunk {chunk_hex} kept failing verification"))))
}
