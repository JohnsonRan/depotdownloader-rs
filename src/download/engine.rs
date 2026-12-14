//! The decoupled 3-stage chunk pipeline:
//! 1. Async Tokio downloaders fetch deduplicated chunks across [`CdnPool`] into pooled buffers.
//! 2. Bounded `rayon` CPU workers decrypt (with pre-expanded [`DepotCipher`]), decompress,
//!    and verify checksums into pooled output buffers.
//! 3. Sharded OS disk writer threads perform lazy single-chunk creation, bounded in-order
//!    sequential coalescing for multi-chunk new files, and LRU-bounded handle reuse.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::time::{Duration, Instant};

use indicatif::{ProgressBar, ProgressDrawTarget, ProgressStyle};
use parking_lot::Mutex;
use tokio::sync::{Notify, Semaphore};

use crate::cdn::{BufPool, CdnPool, DepotRef, PooledBuf};
use crate::depot::chunk::process_chunk_with_cipher_into;
use crate::depot::crypto::{DepotCipher, DepotKey};
use crate::depot::manifest::{ChunkData, ChunkId};
use crate::download::fs_opt::{self, VolumeInfo, write_all_at};
use crate::download::plan::set_executable;
use crate::error::{Error, Result};
use crate::ui::format_bytes;

const NUM_WRITER_SHARDS: usize = 4;
const WRITE_QUEUE_PER_SHARD: usize = 8;
const MAX_OPEN_HANDLES_PER_SHARD: usize = 64;
const MAX_SHARD_REORDER_BYTES: usize = 16 * 1024 * 1024;
const COALESCE_THRESHOLD_BYTES: usize = 256 * 1024;
const MAX_COALESCE_BYTES: usize = 1024 * 1024;
const MAX_RETRIES: u8 = 4;

pub struct FileTask {
    pub path: PathBuf,
    pub display: String,
    pub chunks: Vec<ChunkData>,
    pub lazy_create: bool,
    pub defer_create: bool,
    pub file_size: u64,
    pub sequential_new: bool,
    pub set_executable: bool,
    pub vol_info: VolumeInfo,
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
    id: usize,
    path: PathBuf,
    display: String,
    remaining: AtomicUsize,
    lazy_create: bool,
    defer_create: bool,
    file_size: u64,
    sequential_new: bool,
    set_executable: bool,
    vol_info: VolumeInfo,
}

impl FileSlot {
    /// Returns true when this was the file's last outstanding chunk.
    fn finish_one(&self) -> bool {
        self.remaining.fetch_sub(1, Ordering::AcqRel) == 1
    }
}

fn coalesce_threshold(slot: &FileSlot) -> usize {
    COALESCE_THRESHOLD_BYTES
        .max((slot.vol_info.cluster_size as usize).saturating_mul(4))
        .min(MAX_COALESCE_BYTES / 2)
}

fn io_write_err(path: &Path, e: std::io::Error) -> Error {
    Error::Io(std::io::Error::new(
        e.kind(),
        format!("writing {}: {e}", path.display()),
    ))
}

struct Job {
    depot_index: usize,
    chunk: ChunkData,
    targets: Arc<Vec<(Arc<FileSlot>, u64)>>,
    attempts: u8,
    exclude: Vec<usize>,
}

struct WriteItem {
    depot_index: usize,
    compressed_bytes: u64,
    slot: Arc<FileSlot>,
    offset: u64,
    data: Arc<PooledBuf>,
    targets_remaining: Arc<AtomicUsize>,
}

struct OpenHandleCache {
    max_open: usize,
    tick: u64,
    entries: HashMap<usize, (u64, File)>,
    created: HashSet<usize>,
}

impl OpenHandleCache {
    fn new(max_open: usize) -> Self {
        Self {
            max_open: max_open.max(1),
            tick: 0,
            entries: HashMap::new(),
            created: HashSet::new(),
        }
    }

    fn get_or_open(&mut self, slot: &FileSlot) -> Result<&File> {
        self.tick += 1;
        if !self.entries.contains_key(&slot.id) {
            if self.entries.len() >= self.max_open
                && let Some(&evict_id) = self
                    .entries
                    .iter()
                    .min_by_key(|(_, (t, _))| *t)
                    .map(|(k, _)| k)
            {
                self.entries.remove(&evict_id);
            }
            let f = if slot.defer_create && self.created.insert(slot.id) {
                fs_opt::create_preallocated(
                    &slot.path,
                    slot.file_size,
                    slot.sequential_new,
                    slot.vol_info,
                )
            } else {
                fs_opt::open_for_write(&slot.path, slot.sequential_new)
            }
            .map_err(|e| io_write_err(&slot.path, e))?;
            self.entries.insert(slot.id, (self.tick, f));
        }
        let entry = self.entries.get_mut(&slot.id).unwrap();
        entry.0 = self.tick;
        Ok(&entry.1)
    }

    fn finish(&mut self, file_id: usize) {
        self.entries.remove(&file_id);
        self.created.remove(&file_id);
    }
}

struct FileReorderState {
    slot: Arc<FileSlot>,
    written_up_to: u64,
    buffered_bytes: usize,
    marked_sparse: bool,
    pending: BTreeMap<u64, Arc<PooledBuf>>,
    evicted: BTreeMap<u64, u64>,
}

impl FileReorderState {
    fn new(slot: Arc<FileSlot>) -> Self {
        Self {
            slot,
            written_up_to: 0,
            buffered_bytes: 0,
            marked_sparse: false,
            pending: BTreeMap::new(),
            evicted: BTreeMap::new(),
        }
    }

    fn advance_evicted(&mut self) {
        while let Some(len) = self.evicted.remove(&self.written_up_to) {
            self.written_up_to += len;
        }
    }
}

#[derive(Default, Clone, Copy)]
struct WriterStats {
    write_ns: u64,
    reorder_hits: u64,
    reorder_evictions: u64,
    sparse_guards: u64,
}

struct ShardWriter {
    handles: OpenHandleCache,
    reorder: HashMap<usize, FileReorderState>,
    reorder_bytes: usize,
    max_reorder_bytes: usize,
    coalesce_buf: Vec<u8>,
    stats: WriterStats,
}

impl ShardWriter {
    fn new(max_open: usize, max_reorder_bytes: usize) -> Self {
        Self {
            handles: OpenHandleCache::new(max_open),
            reorder: HashMap::new(),
            reorder_bytes: 0,
            max_reorder_bytes,
            coalesce_buf: Vec::new(),
            stats: WriterStats::default(),
        }
    }

    fn write_item(&mut self, item: &WriteItem) -> Result<()> {
        let t0 = Instant::now();
        if item.slot.lazy_create {
            let mut f = fs_opt::create_single_shot(&item.slot.path)
                .map_err(|e| io_write_err(&item.slot.path, e))?;
            f.write_all(&item.data)
                .map_err(|e| io_write_err(&item.slot.path, e))?;
            drop(f);
            if item.slot.set_executable {
                let _ = set_executable(&item.slot.path, true);
            }
        } else if item.slot.sequential_new {
            self.write_sequential(&item.slot, item.offset, &item.data)?;
        } else {
            let f = self.handles.get_or_open(&item.slot)?;
            write_all_at(f, &item.data, item.offset)
                .map_err(|e| io_write_err(&item.slot.path, e))?;
        }
        self.stats.write_ns += t0.elapsed().as_nanos() as u64;
        Ok(())
    }

    fn write_sequential(
        &mut self,
        slot: &Arc<FileSlot>,
        offset: u64,
        data: &Arc<PooledBuf>,
    ) -> Result<()> {
        let state = self
            .reorder
            .entry(slot.id)
            .or_insert_with(|| FileReorderState::new(slot.clone()));
        state.advance_evicted();

        if offset < state.written_up_to {
            let f = self.handles.get_or_open(slot)?;
            write_all_at(f, data, offset).map_err(|e| io_write_err(&slot.path, e))?;
            return Ok(());
        }

        if offset > state.written_up_to {
            let len = data.len();
            if let Some(prev) = state.pending.insert(offset, data.clone()) {
                state.buffered_bytes -= prev.len();
                self.reorder_bytes -= prev.len();
            }
            state.buffered_bytes += len;
            self.reorder_bytes += len;
            while self.reorder_bytes > self.max_reorder_bytes {
                if !self.evict_one()? {
                    break;
                }
            }
            return Ok(());
        }

        // offset == state.written_up_to: write immediately and coalesce/drain contiguous follow-ups.
        self.write_from_cursor(slot.id, data)?;
        Ok(())
    }

    fn write_coalescing_or_direct(
        &mut self,
        state: &mut FileReorderState,
        off: u64,
        data: &[u8],
    ) -> Result<()> {
        let thresh = coalesce_threshold(&state.slot);
        let next_off = off + data.len() as u64;
        if data.len() < thresh
            && state
                .pending
                .get(&next_off)
                .is_some_and(|n| n.len() < thresh)
        {
            self.coalesce_buf.clear();
            self.coalesce_buf.extend_from_slice(data);
            state.written_up_to = next_off;
            self.drain_into_coalesce(state, thresh);
            let f = self.handles.get_or_open(&state.slot)?;
            write_all_at(f, &self.coalesce_buf, off)
                .map_err(|e| io_write_err(&state.slot.path, e))?;
        } else {
            let f = self.handles.get_or_open(&state.slot)?;
            write_all_at(f, data, off).map_err(|e| io_write_err(&state.slot.path, e))?;
            state.written_up_to = next_off;
        }
        Ok(())
    }

    fn write_from_cursor(&mut self, slot_id: usize, first: &Arc<PooledBuf>) -> Result<()> {
        let mut state = self.reorder.remove(&slot_id).unwrap();
        let res = (|| -> Result<()> {
            let start_off = state.written_up_to;
            self.write_coalescing_or_direct(&mut state, start_off, first)?;

            loop {
                state.advance_evicted();
                let Some((&k, _)) = state.pending.first_key_value() else {
                    break;
                };
                if k != state.written_up_to {
                    break;
                }
                let (off, buf) = state.pending.pop_first().unwrap();
                let len = buf.len();
                state.buffered_bytes -= len;
                self.reorder_bytes -= len;
                self.stats.reorder_hits += 1;
                self.write_coalescing_or_direct(&mut state, off, &buf)?;
            }
            Ok(())
        })();
        self.reorder.insert(slot_id, state);
        res
    }

    fn drain_into_coalesce(&mut self, state: &mut FileReorderState, thresh: usize) {
        while let Some((&k, next)) = state.pending.first_key_value() {
            if k != state.written_up_to
                || next.len() >= thresh
                || self.coalesce_buf.len() + next.len() > MAX_COALESCE_BYTES
            {
                break;
            }
            let (_, buf) = state.pending.pop_first().unwrap();
            let len = buf.len();
            state.buffered_bytes -= len;
            self.reorder_bytes -= len;
            self.stats.reorder_hits += 1;
            self.coalesce_buf.extend_from_slice(&buf);
            state.written_up_to += len as u64;
        }
    }

    fn evict_one(&mut self) -> Result<bool> {
        let Some(&evict_id) = self
            .reorder
            .iter()
            .filter(|(_, st)| !st.pending.is_empty())
            .max_by_key(|(_, st)| st.buffered_bytes)
            .map(|(id, _)| id)
        else {
            return Ok(false);
        };
        let mut state = self.reorder.remove(&evict_id).unwrap();
        let res = (|| -> Result<()> {
            if let Some((off, buf)) = state.pending.pop_first() {
                let len = buf.len();
                state.buffered_bytes -= len;
                self.reorder_bytes -= len;
                let f = self.handles.get_or_open(&state.slot)?;
                if state.slot.vol_info.supports_sparse
                    && !state.marked_sparse
                    && fs_opt::set_sparse(f, true)
                {
                    state.marked_sparse = true;
                    self.stats.sparse_guards += 1;
                }
                write_all_at(f, &buf, off).map_err(|e| io_write_err(&state.slot.path, e))?;
                state.evicted.insert(off, len as u64);
                self.stats.reorder_evictions += 1;
            }
            Ok(())
        })();
        self.reorder.insert(evict_id, state);
        res?;
        Ok(true)
    }

    fn finish_file(&mut self, slot: &FileSlot) -> Result<()> {
        if let Some(state) = self.reorder.remove(&slot.id) {
            let t0 = Instant::now();
            for (off, buf) in state.pending {
                self.reorder_bytes -= buf.len();
                let f = self.handles.get_or_open(&state.slot)?;
                write_all_at(f, &buf, off).map_err(|e| io_write_err(&state.slot.path, e))?;
            }
            if state.marked_sparse {
                let f = self.handles.get_or_open(&state.slot)?;
                let _ = fs_opt::set_sparse(f, false);
            }
            self.stats.write_ns += t0.elapsed().as_nanos() as u64;
        }
        self.handles.finish(slot.id);
        if slot.defer_create && slot.set_executable {
            let _ = set_executable(&slot.path, true);
        }
        Ok(())
    }
}

struct Ctx {
    pool: Arc<CdnPool>,
    cpu: rayon::ThreadPool,
    out_pool: Arc<BufPool>,
    depots: Vec<(DepotRef, DepotCipher)>,
    stats: Vec<(AtomicU64, AtomicU64)>,
    net_bytes: AtomicU64,
    written: AtomicU64,
    net_ns: AtomicU64,
    decrypt_ns: AtomicU64,
    decompress_ns: AtomicU64,
    checksum_ns: AtomicU64,
    pending_jobs: Mutex<VecDeque<Job>>,
    in_flight_jobs: AtomicUsize,
    jobs_notify: Notify,
    unpack_sem: Arc<Semaphore>,
    cancel: Arc<AtomicBool>,
    cancel_notify: Notify,
    first_error: Mutex<Option<Error>>,
    bar: ProgressBar,
    verbose: bool,
}

impl Ctx {
    fn is_cancelled(&self) -> bool {
        self.cancel.load(Ordering::Acquire)
    }

    fn fail(&self, err: Error) {
        {
            let mut first = self.first_error.lock();
            if first.is_none() {
                *first = Some(err);
            }
        }
        self.cancel.store(true, Ordering::SeqCst);
        self.cancel_notify.notify_waiters();
        self.jobs_notify.notify_waiters();
    }
}

/// Download every chunk in `depots`, deduplicating identical chunks within a depot.
pub async fn run(
    pool: Arc<CdnPool>,
    depots: Vec<DepotTask>,
    cfg: EngineConfig,
    cancel: Arc<AtomicBool>,
) -> Result<Vec<DepotStats>> {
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
    let mut job_targets: Vec<Vec<(Arc<FileSlot>, u64)>> = Vec::new();
    let mut index: HashMap<(usize, ChunkId), usize> = HashMap::new();
    let mut total: u64 = 0;
    let mut depot_refs = Vec::with_capacity(depots.len());
    let mut next_file_id: usize = 0;

    // Schedule largest files first (LPT) while keeping chunks ordered by offset inside each file.
    let mut ordered_files: Vec<(usize, u64, FileTask)> = Vec::new();
    for (di, depot) in depots.into_iter().enumerate() {
        depot_refs.push((depot.depot, DepotCipher::new(&depot.key)));
        for mut file in depot.files {
            if file.chunks.is_empty() {
                continue;
            }
            file.chunks.sort_by_key(|c| c.offset);
            let file_bytes: u64 = file.chunks.iter().map(|c| c.uncompressed_len as u64).sum();
            ordered_files.push((di, file_bytes, file));
        }
    }
    ordered_files.sort_by_key(|a| std::cmp::Reverse(a.1));

    for (di, _, file) in ordered_files {
        let file_id = next_file_id;
        next_file_id += 1;
        let slot = Arc::new(FileSlot {
            id: file_id,
            path: file.path,
            display: file.display,
            remaining: AtomicUsize::new(file.chunks.len()),
            lazy_create: file.lazy_create,
            defer_create: file.defer_create,
            file_size: file.file_size,
            sequential_new: file.sequential_new,
            set_executable: file.set_executable,
            vol_info: file.vol_info,
        });
        for chunk in file.chunks {
            total += chunk.uncompressed_len as u64;
            let offset = chunk.offset;
            match index.get(&(di, chunk.id)) {
                Some(&j) => job_targets[j].push((slot.clone(), offset)),
                None => {
                    index.insert((di, chunk.id), jobs.len());
                    jobs.push(Job {
                        depot_index: di,
                        chunk,
                        targets: Arc::new(Vec::new()),
                        attempts: 0,
                        exclude: Vec::new(),
                    });
                    job_targets.push(vec![(slot.clone(), offset)]);
                }
            }
        }
    }
    drop(index);
    for (job, targets) in jobs.iter_mut().zip(job_targets) {
        job.targets = Arc::new(targets);
    }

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
    let cpu_threads = cfg.cpu_threads.max(1);
    let unpack_cap = (cpu_threads * 2).clamp(16, 48);
    let write_queue_total = NUM_WRITER_SHARDS * WRITE_QUEUE_PER_SHARD;
    let out_pool_cap = (unpack_cap + write_queue_total).clamp(32, 128);
    let out_pool = BufPool::new(out_pool_cap, 4 * 1024 * 1024, 1024 * 1024);

    let ctx = Arc::new(Ctx {
        pool: pool.clone(),
        cpu,
        out_pool,
        depots: depot_refs,
        stats: (0..n_depots)
            .map(|_| (AtomicU64::new(0), AtomicU64::new(0)))
            .collect(),
        net_bytes: AtomicU64::new(0),
        written: AtomicU64::new(0),
        net_ns: AtomicU64::new(0),
        decrypt_ns: AtomicU64::new(0),
        decompress_ns: AtomicU64::new(0),
        checksum_ns: AtomicU64::new(0),
        pending_jobs: Mutex::new(VecDeque::from(jobs)),
        in_flight_jobs: AtomicUsize::new(unique),
        jobs_notify: Notify::new(),
        unpack_sem: Arc::new(Semaphore::new(unpack_cap)),
        cancel: cancel.clone(),
        cancel_notify: Notify::new(),
        first_error: Mutex::new(None),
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

    let mut txs: Vec<SyncSender<WriteItem>> = Vec::with_capacity(NUM_WRITER_SHARDS);
    let mut writer_handles = Vec::with_capacity(NUM_WRITER_SHARDS);
    for shard_idx in 0..NUM_WRITER_SHARDS {
        let (tx, rx) = sync_channel(WRITE_QUEUE_PER_SHARD);
        txs.push(tx);
        let ctx = ctx.clone();
        let handle = std::thread::Builder::new()
            .name(format!("disk-writer-{shard_idx}"))
            .spawn(move || run_writer_shard(&ctx, rx))
            .map_err(|e| Error::other(format!("failed to start writer thread: {e}")))?;
        writer_handles.push(handle);
    }
    let writer_txs = Arc::new(txs);

    let reporter = spawn_reporter(ctx.clone(), cfg.progress, total);
    let cancel_watcher = spawn_cancel_watcher(ctx.clone());
    let started = Instant::now();

    let mut workers = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let ctx = ctx.clone();
        let writer_txs = writer_txs.clone();
        workers.push(tokio::spawn(async move {
            download_worker(ctx, writer_txs, concurrency).await;
        }));
    }

    for w in workers {
        let _ = w.await;
    }

    // Drain any still-running Stage 2 CPU tasks before closing Stage 3 channels.
    let _all_permits = ctx.unpack_sem.acquire_many(unpack_cap as u32).await;
    drop(writer_txs);

    let shard_stats = tokio::task::spawn_blocking(move || {
        let mut total_stats = WriterStats::default();
        for h in writer_handles {
            if let Ok(st) = h.join() {
                total_stats.write_ns += st.write_ns;
                total_stats.reorder_hits += st.reorder_hits;
                total_stats.reorder_evictions += st.reorder_evictions;
                total_stats.sparse_guards += st.sparse_guards;
            }
        }
        total_stats
    })
    .await
    .map_err(|e| Error::other(format!("writer join failed: {e}")))?;

    reporter.abort();
    cancel_watcher.abort();
    bar.finish_and_clear();

    if let Some(e) = ctx.first_error.lock().take() {
        return Err(e);
    }
    if cancel.load(Ordering::SeqCst) {
        return Err(Error::Cancelled);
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
    let (dl_hits, dl_allocs) = pool.buf_pool_stats();
    let (out_hits, out_allocs) = ctx.out_pool.stats();
    tracing::debug!(
        "pipeline stats: net_wait={:.2}s decrypt={:.2}s decompress={:.2}s checksum={:.2}s write={:.2}s reorder_hits={} reorder_evictions={} sparse_guards={} dl_buf_pool={}/{} out_buf_pool={}/{}",
        ctx.net_ns.load(Ordering::Relaxed) as f64 / 1e9,
        ctx.decrypt_ns.load(Ordering::Relaxed) as f64 / 1e9,
        ctx.decompress_ns.load(Ordering::Relaxed) as f64 / 1e9,
        ctx.checksum_ns.load(Ordering::Relaxed) as f64 / 1e9,
        shard_stats.write_ns as f64 / 1e9,
        shard_stats.reorder_hits,
        shard_stats.reorder_evictions,
        shard_stats.sparse_guards,
        dl_hits,
        dl_hits + dl_allocs,
        out_hits,
        out_hits + out_allocs,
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

fn spawn_cancel_watcher(ctx: Arc<Ctx>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        loop {
            tick.tick().await;
            if ctx.is_cancelled() {
                ctx.cancel_notify.notify_waiters();
                ctx.jobs_notify.notify_waiters();
                break;
            }
        }
    })
}

async fn wait_cancelled(ctx: &Ctx) {
    loop {
        let notified = ctx.cancel_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if ctx.is_cancelled() {
            return;
        }
        notified.await;
    }
}

async fn download_worker(
    ctx: Arc<Ctx>,
    writer_txs: Arc<Vec<SyncSender<WriteItem>>>,
    concurrency: usize,
) {
    loop {
        let job = loop {
            if ctx.is_cancelled() {
                return;
            }
            let notified = ctx.jobs_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(job) = ctx.pending_jobs.lock().pop_front() {
                break job;
            }
            if ctx.in_flight_jobs.load(Ordering::Acquire) == 0 {
                return;
            }
            tokio::select! {
                _ = &mut notified => {}
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                _ = wait_cancelled(&ctx) => return,
            }
        };

        let (depot, _) = &ctx.depots[job.depot_index];
        let depot = *depot;
        let chunk_hex = job.chunk.id.to_hex();
        let path = format!("depot/{}/chunk/{}", depot.depot_id, chunk_hex);
        let expected = (job.chunk.compressed_len > 0).then_some(job.chunk.compressed_len as u64);
        let tail_mode = ctx.in_flight_jobs.load(Ordering::Acquire) <= (concurrency / 2).max(4);

        let t0 = Instant::now();
        let dl = ctx
            .pool
            .download_chunk(depot, &path, expected, job.exclude.clone(), tail_mode);
        let dl_res = tokio::select! {
            r = dl => r,
            _ = wait_cancelled(&ctx) => return,
        };
        ctx.net_ns
            .fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);

        let (data, endpoint) = match dl_res {
            Ok(v) => v,
            Err(e) => {
                ctx.fail(Error::other(format!(
                    "Failed to find any server with chunk {chunk_hex} for depot {}: {e}",
                    depot.depot_id
                )));
                return;
            }
        };

        let compressed = data.len() as u64;
        ctx.net_bytes.fetch_add(compressed, Ordering::Relaxed);

        let permit = tokio::select! {
            p = ctx.unpack_sem.clone().acquire_owned() => match p {
                Ok(p) => p,
                Err(_) => return,
            },
            _ = wait_cancelled(&ctx) => return,
        };

        let ctx_cpu = ctx.clone();
        let txs = writer_txs.clone();
        ctx.cpu.spawn(move || {
            unpack_and_dispatch(&ctx_cpu, job, data, endpoint, compressed, &txs);
            drop(txs);
            drop(permit);
        });
    }
}

fn unpack_and_dispatch(
    ctx: &Ctx,
    mut job: Job,
    mut data: PooledBuf,
    endpoint: usize,
    compressed: u64,
    writer_txs: &[SyncSender<WriteItem>],
) {
    if ctx.is_cancelled() {
        return;
    }
    let (_, cipher) = &ctx.depots[job.depot_index];
    let mut out = ctx.out_pool.checkout(job.chunk.uncompressed_len as usize);
    let res = process_chunk_with_cipher_into(
        &mut data,
        cipher,
        job.chunk.uncompressed_len,
        job.chunk.checksum,
        out.as_vec_mut(),
    );
    drop(data);

    match res {
        Ok(timings) => {
            ctx.decrypt_ns
                .fetch_add(timings.decrypt_ns, Ordering::Relaxed);
            ctx.decompress_ns
                .fetch_add(timings.decompress_ns, Ordering::Relaxed);
            ctx.checksum_ns
                .fetch_add(timings.checksum_ns, Ordering::Relaxed);

            let shared_out = Arc::new(out);
            let targets_remaining = Arc::new(AtomicUsize::new(job.targets.len()));
            for (slot, offset) in job.targets.iter() {
                if ctx.is_cancelled() {
                    break;
                }
                let shard = slot.id % writer_txs.len();
                let item = WriteItem {
                    depot_index: job.depot_index,
                    compressed_bytes: compressed,
                    slot: slot.clone(),
                    offset: *offset,
                    data: shared_out.clone(),
                    targets_remaining: targets_remaining.clone(),
                };
                if writer_txs[shard].send(item).is_err() {
                    break;
                }
            }
        }
        Err(Error::Corrupt(msg)) => {
            let chunk_hex = job.chunk.id.to_hex();
            tracing::warn!(
                "chunk {chunk_hex} from endpoint #{endpoint} failed verification: {msg}"
            );
            ctx.pool.report_corrupt(endpoint);
            if job.attempts + 1 < MAX_RETRIES && !ctx.is_cancelled() {
                job.attempts += 1;
                if !job.exclude.contains(&endpoint) {
                    job.exclude.push(endpoint);
                }
                ctx.pending_jobs.lock().push_front(job);
                ctx.jobs_notify.notify_one();
            } else {
                ctx.fail(Error::Corrupt(msg));
            }
        }
        Err(e) => ctx.fail(e),
    }
}

fn run_writer_shard(ctx: &Ctx, rx: Receiver<WriteItem>) -> WriterStats {
    let mut writer = ShardWriter::new(MAX_OPEN_HANDLES_PER_SHARD, MAX_SHARD_REORDER_BYTES);
    for item in rx {
        if ctx.is_cancelled() {
            break;
        }
        if let Err(e) = writer.write_item(&item) {
            ctx.fail(e);
            break;
        }
        let nbytes = item.data.len() as u64;
        let (c, u) = &ctx.stats[item.depot_index];
        u.fetch_add(nbytes, Ordering::Relaxed);
        ctx.written.fetch_add(nbytes, Ordering::Relaxed);
        ctx.bar.inc(nbytes);
        if item.slot.finish_one() {
            if let Err(e) = writer.finish_file(&item.slot) {
                ctx.fail(e);
                break;
            }
            if ctx.verbose {
                ctx.bar.println(format!("Finished {}", item.slot.display));
            }
        }
        if item.targets_remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            c.fetch_add(item.compressed_bytes, Ordering::Relaxed);
            if ctx.in_flight_jobs.fetch_sub(1, Ordering::AcqRel) == 1 {
                ctx.jobs_notify.notify_waiters();
            }
        }
    }
    writer.stats
}

fn print_endpoint_summary(pool: &CdnPool) {
    let mut used: Vec<_> = pool
        .endpoints()
        .into_iter()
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn make_pooled(pool: &Arc<BufPool>, data: &[u8]) -> Arc<PooledBuf> {
        let mut b = pool.checkout(data.len());
        b.as_vec_mut().extend_from_slice(data);
        Arc::new(b)
    }

    #[test]
    fn sharded_writer_reorders_out_of_order_chunks_and_evicts_under_budget() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("big.bin");
        {
            let f = File::create(&path).unwrap();
            f.set_len(20).unwrap();
        }
        let pool = BufPool::new(8, 4096, 1024);
        let slot = Arc::new(FileSlot {
            id: 0,
            path: path.clone(),
            display: "big.bin".into(),
            remaining: AtomicUsize::new(5),
            lazy_create: false,
            defer_create: false,
            file_size: 20,
            sequential_new: true,
            set_executable: false,
            vol_info: VolumeInfo::default(),
        });

        // Budget of 8 bytes forces eviction when > 8 bytes sit out-of-order before offset 0 arrives.
        let mut writer = ShardWriter::new(4, 8);
        for (off, bytes) in [
            (4u64, b"BBBB".as_slice()),
            (8, b"CCCC"),
            (12, b"DDDD"),
            (16, b"EEEE"),
        ] {
            let item = WriteItem {
                depot_index: 0,
                compressed_bytes: 0,
                slot: slot.clone(),
                offset: off,
                data: make_pooled(&pool, bytes),
                targets_remaining: Arc::new(AtomicUsize::new(1)),
            };
            writer.write_item(&item).unwrap();
        }
        assert!(writer.stats.reorder_evictions > 0);
        assert!(writer.reorder_bytes <= 8);

        let head = WriteItem {
            depot_index: 0,
            compressed_bytes: 0,
            slot: slot.clone(),
            offset: 0,
            data: make_pooled(&pool, b"AAAA"),
            targets_remaining: Arc::new(AtomicUsize::new(1)),
        };
        writer.write_item(&head).unwrap();
        writer.finish_file(&slot).unwrap();

        assert_eq!(writer.reorder_bytes, 0);
        assert!(writer.stats.reorder_hits > 0);
        assert_eq!(fs::read(&path).unwrap(), b"AAAABBBBCCCCDDDDEEEE");
    }

    #[test]
    fn sharded_writer_lazy_creates_single_chunk_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("single.txt");
        let pool = BufPool::new(2, 4096, 1024);
        let slot = Arc::new(FileSlot {
            id: 1,
            path: path.clone(),
            display: "single.txt".into(),
            remaining: AtomicUsize::new(1),
            lazy_create: true,
            defer_create: false,
            file_size: 10,
            sequential_new: false,
            set_executable: true,
            vol_info: VolumeInfo::default(),
        });
        let mut writer = ShardWriter::new(4, 1024);
        let item = WriteItem {
            depot_index: 0,
            compressed_bytes: 0,
            slot: slot.clone(),
            offset: 0,
            data: make_pooled(&pool, b"hello lazy"),
            targets_remaining: Arc::new(AtomicUsize::new(1)),
        };
        writer.write_item(&item).unwrap();
        writer.finish_file(&slot).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"hello lazy");
    }

    #[test]
    fn sharded_writer_defers_create_and_survives_lru_eviction_without_truncating() {
        let dir = tempfile::tempdir().unwrap();
        let vol = VolumeInfo::probe(dir.path());
        let pool = BufPool::new(4, 4096, 1024);
        let target_path = dir.path().join("deferred.bin");
        let other_path = dir.path().join("other.bin");

        let slot0 = Arc::new(FileSlot {
            id: 0,
            path: target_path.clone(),
            display: "deferred.bin".into(),
            remaining: AtomicUsize::new(2),
            lazy_create: false,
            defer_create: true,
            file_size: 8,
            sequential_new: true,
            set_executable: false,
            vol_info: vol,
        });
        let slot1 = Arc::new(FileSlot {
            id: 1,
            path: other_path.clone(),
            display: "other.bin".into(),
            remaining: AtomicUsize::new(1),
            lazy_create: false,
            defer_create: true,
            file_size: 4,
            sequential_new: false,
            set_executable: false,
            vol_info: vol,
        });

        // Cache size 1 forces slot0's handle to be evicted when slot1 opens.
        let mut writer = ShardWriter::new(1, 1024);
        assert!(!target_path.exists());
        writer
            .write_item(&WriteItem {
                depot_index: 0,
                compressed_bytes: 0,
                slot: slot0.clone(),
                offset: 0,
                data: make_pooled(&pool, b"PART"),
                targets_remaining: Arc::new(AtomicUsize::new(1)),
            })
            .unwrap();
        assert!(target_path.exists());

        // Writing slot1 evicts slot0's handle from cache.
        writer
            .write_item(&WriteItem {
                depot_index: 0,
                compressed_bytes: 0,
                slot: slot1.clone(),
                offset: 0,
                data: make_pooled(&pool, b"OTHR"),
                targets_remaining: Arc::new(AtomicUsize::new(1)),
            })
            .unwrap();
        writer.finish_file(&slot1).unwrap();

        // Re-opening slot0 must NOT truncate the earlier PART write!
        writer
            .write_item(&WriteItem {
                depot_index: 0,
                compressed_bytes: 0,
                slot: slot0.clone(),
                offset: 4,
                data: make_pooled(&pool, b"TWOO"),
                targets_remaining: Arc::new(AtomicUsize::new(1)),
            })
            .unwrap();
        writer.finish_file(&slot0).unwrap();

        assert_eq!(fs::read(&target_path).unwrap(), b"PARTTWOO");
        assert_eq!(fs::read(&other_path).unwrap(), b"OTHR");
    }

    #[test]
    fn open_handle_cache_evicts_lru_without_losing_writes() {
        let dir = tempfile::tempdir().unwrap();
        let mut cache = OpenHandleCache::new(2);
        let slots: Vec<Arc<FileSlot>> = (0..4)
            .map(|i| {
                let p = dir.path().join(format!("f{i}.bin"));
                let f = File::create(&p).unwrap();
                f.set_len(4).unwrap();
                Arc::new(FileSlot {
                    id: i,
                    path: p,
                    display: format!("f{i}.bin"),
                    remaining: AtomicUsize::new(1),
                    lazy_create: false,
                    defer_create: false,
                    file_size: 4,
                    sequential_new: false,
                    set_executable: false,
                    vol_info: VolumeInfo::default(),
                })
            })
            .collect();

        for (i, slot) in slots.iter().enumerate() {
            let f = cache.get_or_open(slot).unwrap();
            write_all_at(f, &[b'A' + i as u8; 4], 0).unwrap();
            assert!(cache.entries.len() <= 2);
        }
        // Re-open evicted slot 0 and overwrite.
        let f0 = cache.get_or_open(&slots[0]).unwrap();
        write_all_at(f0, b"ZZZZ", 0).unwrap();
        assert!(cache.entries.len() <= 2);

        assert_eq!(fs::read(&slots[0].path).unwrap(), b"ZZZZ");
        assert_eq!(fs::read(&slots[1].path).unwrap(), b"BBBB");
        assert_eq!(fs::read(&slots[2].path).unwrap(), b"CCCC");
        assert_eq!(fs::read(&slots[3].path).unwrap(), b"DDDD");
    }
}
