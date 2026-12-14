//! Per-file planning before downloading: pre-allocation, validation of existing files and
//! delta reuse of chunks from the previously installed manifest.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use rayon::prelude::*;

use crate::depot::chunk::adler_hash;
use crate::depot::manifest::{ChunkData, ChunkId, FileData};
use crate::download::fs_opt::{self, VolumeInfo, read_exact_at};
use crate::error::{Error, Result};

pub struct PlannedFile {
    pub path: PathBuf,
    pub needed: Vec<ChunkData>,
    pub lazy_create: bool,
    pub defer_create: bool,
    pub file_size: u64,
    pub sequential_new: bool,
    pub set_executable: bool,
}

/// Path of a manifest entry below `root`, with the platform's separators.
pub fn join_manifest_path(root: &Path, name: &str) -> PathBuf {
    let mut p = root.to_path_buf();
    for part in name.split('/').filter(|s| !s.is_empty()) {
        p.push(part);
    }
    p
}

pub fn display_path(p: &Path) -> String {
    p.display().to_string()
}

const MAX_RETAINED_VERIFY_BUF: usize = 4 * 1024 * 1024;
const TRIMMED_VERIFY_BUF: usize = 1024 * 1024;

thread_local! {
    static VERIFY_BUF: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

fn with_verify_buf<R>(f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
    VERIFY_BUF.with(|cell| {
        let mut buf = cell.borrow_mut();
        let res = f(&mut buf);
        if buf.capacity() > MAX_RETAINED_VERIFY_BUF {
            buf.truncate(TRIMMED_VERIFY_BUF);
            buf.shrink_to(TRIMMED_VERIFY_BUF);
        }
        res
    })
}

fn chunk_matches(
    f: &File,
    offset: u64,
    len: u32,
    checksum: u32,
    buf: &mut Vec<u8>,
) -> std::io::Result<bool> {
    let len = len as usize;
    if buf.len() < len {
        buf.resize(len, 0);
    }
    let slice = &mut buf[..len];
    if !read_exact_at(f, offset, slice)? {
        return Ok(false);
    }
    Ok(adler_hash(slice) == checksum)
}

fn alloc_err(path: &Path, e: std::io::Error) -> Error {
    Error::other(format!("Failed to allocate file {}: {e}", path.display()))
}

#[cfg(unix)]
pub fn set_executable(path: &Path, exec: bool) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let meta = fs::metadata(path)?;
    let mut perm = meta.permissions();
    let mode = perm.mode();
    let new = if exec {
        mode | ((mode & 0o444) >> 2)
    } else {
        mode & !0o111
    };
    if new != mode {
        perm.set_mode(new);
        fs::set_permissions(path, perm)?;
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn set_executable(_path: &Path, _exec: bool) -> std::io::Result<()> {
    Ok(())
}

fn remove_symlink_path(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        #[cfg(windows)]
        Err(err) => fs::remove_dir(path).map_err(|_| err),
        #[cfg(not(windows))]
        Err(err) => Err(err),
    }
}

/// Remove an obsolete file or symlink without following symlink targets or removing directories.
pub fn remove_obsolete_path(path: &Path) -> bool {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    let ft = meta.file_type();
    if ft.is_file() {
        fs::remove_file(path).is_ok()
    } else if ft.is_symlink() {
        remove_symlink_path(path).is_ok()
    } else {
        false
    }
}

fn create_symlink(final_path: &Path, raw_target: &str) -> Result<()> {
    if raw_target.is_empty() {
        eprintln!(
            "Warning: skipping symlink {} with empty target.",
            final_path.display()
        );
        return Ok(());
    }

    let target = if cfg!(windows) {
        raw_target.replace('/', "\\")
    } else {
        raw_target.replace('\\', "/")
    };

    if fs::read_link(final_path).ok().as_deref() == Some(Path::new(&target)) {
        return Ok(());
    }

    if let Ok(meta) = fs::symlink_metadata(final_path) {
        if meta.file_type().is_symlink() {
            let _ = remove_symlink_path(final_path);
        } else if meta.file_type().is_file() {
            let _ = fs::remove_file(final_path);
        }
    }

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&target, final_path)?;
        Ok(())
    }
    #[cfg(windows)]
    {
        let is_dir = final_path
            .parent()
            .map(|p| p.join(&target))
            .is_some_and(|p| p.is_dir());
        let res = if is_dir {
            std::os::windows::fs::symlink_dir(&target, final_path)
        } else {
            std::os::windows::fs::symlink_file(&target, final_path)
        };
        match res {
            Ok(()) => Ok(()),
            Err(e)
                if e.kind() == std::io::ErrorKind::PermissionDenied
                    || e.raw_os_error() == Some(1314) =>
            {
                eprintln!(
                    "Warning: could not create symlink {} -> {target} ({e}); enable Developer Mode or run as Administrator to create symlinks on Windows.",
                    final_path.display()
                );
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }
}

fn chunks_contiguous_from_zero(chunks: &[ChunkData], file_size: u64) -> bool {
    if chunks.is_empty() {
        return file_size == 0;
    }
    let mut cursor = 0u64;
    let mut in_order = true;
    for c in chunks {
        if c.offset != cursor {
            in_order = false;
            break;
        }
        cursor += c.uncompressed_len as u64;
    }
    if in_order {
        return cursor == file_size;
    }
    let mut spans: Vec<(u64, u32)> = chunks
        .iter()
        .map(|c| (c.offset, c.uncompressed_len))
        .collect();
    spans.sort_unstable_by_key(|&(off, _)| off);
    let mut pos = 0u64;
    for (off, len) in spans {
        if off != pos {
            return false;
        }
        pos += len as u64;
    }
    pos == file_size
}

/// Decide which chunks of `file` must be downloaded, preparing the target file on disk.
pub fn plan_file(
    install_dir: &Path,
    staging_dir: &Path,
    file: &FileData,
    old: Option<&FileData>,
    verify_all: bool,
    verbose: bool,
) -> Result<PlannedFile> {
    plan_file_with_staging(
        install_dir,
        staging_dir,
        file,
        old,
        verify_all,
        verbose,
        true,
    )
}

/// Like [`plan_file`], skipping staging cleanup lookups when `staging_non_empty` is false.
pub fn plan_file_with_staging(
    install_dir: &Path,
    staging_dir: &Path,
    file: &FileData,
    old: Option<&FileData>,
    verify_all: bool,
    verbose: bool,
    staging_non_empty: bool,
) -> Result<PlannedFile> {
    let vol = VolumeInfo::probe(install_dir);
    plan_file_with_options(
        install_dir,
        staging_dir,
        file,
        old,
        false,
        verify_all,
        verbose,
        staging_non_empty,
        vol,
    )
}

/// Full planning entrypoint taking pre-probed [`VolumeInfo`] and staging directory hint.
///
/// `revalidate` marks a file that an interrupted run may have written: its contents are an
/// unknown mix of `old` and `file`, so it is checked against `file` chunk by chunk. `old` then
/// only supplies the previous executable flag.
#[allow(clippy::too_many_arguments)]
pub fn plan_file_with_options(
    install_dir: &Path,
    staging_dir: &Path,
    file: &FileData,
    old: Option<&FileData>,
    revalidate: bool,
    verify_all: bool,
    verbose: bool,
    staging_non_empty: bool,
    vol: VolumeInfo,
) -> Result<PlannedFile> {
    let final_path = join_manifest_path(install_dir, &file.name);
    let staging_path = join_manifest_path(staging_dir, &file.name);

    // May still exist if a previous run exited before cleanup.
    if staging_non_empty && staging_path.exists() {
        let _ = fs::remove_file(&staging_path);
    }

    if file.is_symlink() {
        create_symlink(&final_path, &file.link_target)?;
        return Ok(PlannedFile {
            path: final_path,
            needed: Vec::new(),
            lazy_create: false,
            defer_create: false,
            file_size: 0,
            sequential_new: false,
            set_executable: false,
        });
    }

    // Remove any existing symlink in one stat call so we never follow it when writing.
    let existed = match fs::symlink_metadata(&final_path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            remove_symlink_path(&final_path)?;
            false
        }
        Ok(_) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(e.into()),
    };

    let exec = file.is_executable();
    if !existed {
        if file.chunks.is_empty() {
            let f = File::create(&final_path).map_err(|e| alloc_err(&final_path, e))?;
            f.set_len(file.size)
                .map_err(|e| alloc_err(&final_path, e))?;
            if exec {
                let _ = set_executable(&final_path, true);
            }
            return Ok(PlannedFile {
                path: final_path,
                needed: Vec::new(),
                lazy_create: false,
                defer_create: false,
                file_size: file.size,
                sequential_new: false,
                set_executable: false,
            });
        }
        if file.chunks.len() == 1
            && file.chunks[0].offset == 0
            && file.chunks[0].uncompressed_len as u64 == file.size
        {
            return Ok(PlannedFile {
                path: final_path,
                needed: file.chunks.clone(),
                lazy_create: true,
                defer_create: false,
                file_size: file.size,
                sequential_new: false,
                set_executable: exec,
            });
        }
        let sequential_new =
            file.chunks.len() > 1 && chunks_contiguous_from_zero(&file.chunks, file.size);
        return Ok(PlannedFile {
            path: final_path,
            needed: file.chunks.clone(),
            lazy_create: false,
            defer_create: true,
            file_size: file.size,
            sequential_new,
            set_executable: exec,
        });
    }

    if verbose && (verify_all || revalidate || old.is_none()) {
        println!("Validating {}", final_path.display());
    }
    let needed: Vec<ChunkData> = match old {
        _ if revalidate => validate_in_place(&final_path, file)?,
        Some(prev) if prev.hash != file.hash => {
            update_from_old(&final_path, &staging_path, file, prev, vol)?
        }
        Some(_) if !verify_all => Vec::new(),
        _ => validate_in_place(&final_path, file)?,
    };

    let old_exec = old.is_some_and(|o| o.is_executable());
    if exec && !old_exec {
        let _ = set_executable(&final_path, true);
    } else if !exec && old_exec {
        let _ = set_executable(&final_path, false);
    }

    Ok(PlannedFile {
        path: final_path,
        needed,
        lazy_create: false,
        defer_create: false,
        file_size: file.size,
        sequential_new: false,
        set_executable: false,
    })
}

/// Check each target offset, not just each chunk ID: identical chunks can occur more than once.
fn validate_in_place(path: &Path, file: &FileData) -> Result<Vec<ChunkData>> {
    let f = fs_opt::open_for_sequential_read(path)?;
    if f.metadata()?.len() != file.size {
        fs_opt::open_for_write(path, false)?
            .set_len(file.size)
            .map_err(|e| alloc_err(path, e))?;
    }
    let mut chunks: Vec<&ChunkData> = file.chunks.iter().collect();
    chunks.sort_by_key(|c| c.offset);

    if chunks.len() >= 32 && file.size >= 32 * 1024 * 1024 {
        drop(f);
        let groups: Vec<Result<Vec<ChunkData>>> = chunks
            .par_chunks(16)
            .map_init(
                || (fs_opt::open_for_sequential_read(path), Vec::new()),
                |(handle_res, buf), group| -> Result<Vec<ChunkData>> {
                    let f = match handle_res {
                        Ok(f) => f,
                        Err(e) => {
                            return Err(Error::Io(std::io::Error::new(
                                e.kind(),
                                format!("opening {}: {e}", path.display()),
                            )));
                        }
                    };
                    let mut missing = Vec::new();
                    for &c in group {
                        if !chunk_matches(f, c.offset, c.uncompressed_len, c.checksum, buf)? {
                            missing.push(c.clone());
                        }
                    }
                    if let (Some(first), Some(last)) = (group.first(), group.last()) {
                        let end = last.offset + last.uncompressed_len as u64;
                        fs_opt::advise_dontneed(f, first.offset, end.saturating_sub(first.offset));
                    }
                    Ok(missing)
                },
            )
            .collect();
        let mut needed = Vec::new();
        for g in groups {
            needed.extend(g?);
        }
        return Ok(needed);
    }

    let mut needed = Vec::new();
    with_verify_buf(|buf| -> Result<()> {
        for c in chunks {
            if !chunk_matches(&f, c.offset, c.uncompressed_len, c.checksum, buf)? {
                needed.push(c.clone());
            }
        }
        Ok(())
    })?;
    Ok(needed)
}

/// Reuse chunks shared with the old version of the file, returning the chunks to download.
fn update_from_old(
    final_path: &Path,
    staging_path: &Path,
    file: &FileData,
    old: &FileData,
    vol: VolumeInfo,
) -> Result<Vec<ChunkData>> {
    let old_by_id: HashMap<ChunkId, &ChunkData> = old.chunks.iter().map(|c| (c.id, c)).collect();
    let mut needed = Vec::new();
    let mut matches: Vec<(&ChunkData, &ChunkData)> = Vec::new();
    for c in &file.chunks {
        match old_by_id.get(&c.id) {
            Some(o) => matches.push((o, c)),
            None => needed.push(c.clone()),
        }
    }
    matches.sort_by_key(|(o, _)| o.offset);

    let mut copies = Vec::new();
    {
        let f = fs_opt::open_for_sequential_read(final_path)?;
        with_verify_buf(|buf| -> Result<()> {
            for (o, n) in matches {
                if chunk_matches(&f, o.offset, o.uncompressed_len, o.checksum, buf)? {
                    copies.push((o, n));
                } else {
                    needed.push(n.clone());
                }
            }
            Ok(())
        })?;
    }

    if copies.iter().all(|(o, n)| o.offset == n.offset) {
        // Every reusable chunk is already in place: patch the file directly.
        let f = fs_opt::open_for_write(final_path, false)?;
        f.set_len(file.size).map_err(|e| {
            Error::other(format!(
                "Failed to resize file to expected size {}: {e}",
                final_path.display()
            ))
        })?;
        return Ok(needed);
    }

    struct CopyRun<'a> {
        src_off: u64,
        dst_off: u64,
        len: u64,
        chunks: Vec<&'a ChunkData>,
    }

    let mut runs: Vec<CopyRun<'_>> = Vec::new();
    for (o, n) in copies {
        let len = o.uncompressed_len as u64;
        if let Some(last) = runs.last_mut()
            && last.src_off + last.len == o.offset
            && last.dst_off + last.len == n.offset
        {
            last.len += len;
            last.chunks.push(n);
        } else {
            runs.push(CopyRun {
                src_off: o.offset,
                dst_off: n.offset,
                len,
                chunks: vec![n],
            });
        }
    }

    // Chunks moved: rebuild the file from a staged copy of the old one.
    if let Some(parent) = staging_path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::rename(final_path, staging_path)?;
    {
        let src = fs_opt::open_for_sequential_read(staging_path)?;
        let dst = File::create(final_path)?;
        dst.set_len(file.size).map_err(|e| {
            Error::other(format!(
                "Failed to resize file to expected size {}: {e}",
                final_path.display()
            ))
        })?;
        with_verify_buf(|buf| -> Result<()> {
            for run in runs {
                let res = fs_opt::clone_or_copy_range(
                    &src,
                    run.src_off,
                    &dst,
                    run.dst_off,
                    run.len,
                    vol,
                    buf,
                )?;
                if res.eof {
                    needed.extend(run.chunks.into_iter().cloned());
                }
            }
            Ok(())
        })?;
        fs_opt::advise_dontneed(&src, 0, 0);
    }
    fs::remove_file(staging_path)?;
    Ok(needed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha1::{Digest, Sha1};

    fn manifest_file(data: &[u8]) -> FileData {
        FileData {
            name: "game.bin".into(),
            name_hash: Default::default(),
            flags: 0,
            size: data.len() as u64,
            hash: Sha1::digest(data).to_vec().into(),
            link_target: String::new(),
            chunks: data
                .chunks(4)
                .enumerate()
                .map(|(i, chunk)| ChunkData {
                    id: ChunkId(Sha1::digest(chunk).into()),
                    checksum: adler_hash(chunk),
                    offset: (i * 4) as u64,
                    compressed_len: 0,
                    uncompressed_len: chunk.len() as u32,
                })
                .collect(),
        }
    }

    fn plan(existing: &[u8], old: &[u8], target: &[u8], verify: bool) -> (Vec<u64>, Vec<u8>) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let file = manifest_file(target);
        fs::write(root.join(&file.name), existing).unwrap();
        let previous = manifest_file(old);
        let planned = plan_file(
            root,
            &root.join("staging"),
            &file,
            Some(&previous),
            verify,
            false,
        )
        .unwrap();
        let offsets = planned.needed.iter().map(|c| c.offset).collect();
        (offsets, fs::read(planned.path).unwrap())
    }

    #[test]
    fn validate_removes_trailing_bytes_without_downloading() {
        for target in [b"data".as_slice(), b""] {
            let (needed, contents) = plan(b"dataextra", target, target, true);
            assert!(needed.is_empty());
            assert_eq!(contents, target);
        }
    }

    #[test]
    fn validate_checks_each_occurrence_of_a_repeated_chunk() {
        let target = b"datadata";
        for (existing, damaged) in [(b"xxxxdata", 0), (b"dataxxxx", 4)] {
            let (needed, _) = plan(existing, target, target, true);
            assert_eq!(needed, [damaged]);
        }
    }

    #[test]
    fn truncated_file_needs_only_the_incomplete_chunk() {
        let target = b"datafile";
        let (needed, contents) = plan(b"datafi", target, target, true);
        assert_eq!(needed, [4]);
        assert_eq!(contents.len(), target.len());
    }

    #[test]
    fn update_reuses_moved_chunks_before_fetching_new_ones() {
        let old = b"datafile";
        let (needed, contents) = plan(old, old, b"filedata1234", false);
        assert_eq!(needed, [8]);
        assert_eq!(&contents[..8], b"filedata");
    }

    /// Plan a file an interrupted run may have written, as a resumed update does.
    fn plan_resumed(existing: &[u8], old: &[u8], target: &[u8]) -> (Vec<u64>, Vec<u8>) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let file = manifest_file(target);
        fs::write(root.join(&file.name), existing).unwrap();
        let previous = manifest_file(old);
        let planned = plan_file_with_options(
            root,
            &root.join("staging"),
            &file,
            Some(&previous),
            true,
            false,
            false,
            true,
            VolumeInfo::probe(root),
        )
        .unwrap();
        let mut offsets: Vec<u64> = planned.needed.iter().map(|c| c.offset).collect();
        offsets.sort_unstable();
        (offsets, fs::read(planned.path).unwrap())
    }

    #[test]
    fn resumed_update_keeps_chunks_the_interrupted_run_already_placed() {
        // The interrupted run moved the reused chunks and stopped before the new one arrived.
        let (needed, contents) = plan_resumed(b"filedata\0\0\0\0", b"datafile", b"filedata1234");
        assert_eq!(needed, [8]);
        assert_eq!(&contents[..8], b"filedata");
    }

    #[test]
    fn resumed_file_with_unchanged_hash_is_still_checked() {
        let target = b"datafile";
        let (needed, _) = plan_resumed(b"data\0\0\0\0", target, target);
        assert_eq!(needed, [4]);
    }

    fn create_test_symlink(target: &str, link: &Path) -> bool {
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(target, link).unwrap();
            true
        }
        #[cfg(windows)]
        {
            let is_dir = link
                .parent()
                .map(|p| p.join(target))
                .is_some_and(|p| p.is_dir());
            let res = if is_dir {
                std::os::windows::fs::symlink_dir(target, link)
            } else {
                std::os::windows::fs::symlink_file(target, link)
            };
            match res {
                Ok(()) => true,
                Err(e)
                    if e.kind() == std::io::ErrorKind::PermissionDenied
                        || e.raw_os_error() == Some(1314) =>
                {
                    false
                }
                Err(e) => panic!("unexpected symlink error: {e}"),
            }
        }
    }

    #[test]
    fn symlink_entry_never_creates_regular_file() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let file = FileData {
            name: "libfoo.so".into(),
            name_hash: Default::default(),
            flags: crate::depot::manifest::flags::SYMLINK,
            size: 0,
            hash: Default::default(),
            link_target: "libfoo.so.1".into(),
            chunks: Vec::new(),
        };
        let planned = plan_file(root, &root.join("staging"), &file, None, false, false).unwrap();
        assert!(planned.needed.is_empty());
        assert!(!fs::symlink_metadata(&planned.path).is_ok_and(|m| m.file_type().is_file()));
        #[cfg(unix)]
        assert!(
            fs::symlink_metadata(&planned.path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        if fs::symlink_metadata(&planned.path).is_ok_and(|m| m.file_type().is_symlink()) {
            assert_eq!(
                fs::read_link(&planned.path).unwrap(),
                Path::new("libfoo.so.1")
            );
        }
    }

    #[test]
    fn empty_target_symlink_is_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let file = FileData {
            name: "empty_link".into(),
            name_hash: Default::default(),
            flags: crate::depot::manifest::flags::SYMLINK,
            size: 0,
            hash: Default::default(),
            link_target: String::new(),
            chunks: Vec::new(),
        };
        let planned = plan_file(root, &root.join("staging"), &file, None, false, false).unwrap();
        assert!(planned.needed.is_empty());
        assert!(fs::symlink_metadata(&planned.path).is_err());
    }

    #[test]
    fn remove_obsolete_path_handles_files_dirs_and_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();

        let reg = root.join("reg.txt");
        fs::write(&reg, b"bye").unwrap();
        assert!(remove_obsolete_path(&reg));
        assert!(!reg.exists());

        let subdir = root.join("subdir");
        fs::create_dir(&subdir).unwrap();
        assert!(!remove_obsolete_path(&subdir));
        assert!(subdir.is_dir());

        let target = root.join("target.txt");
        fs::write(&target, b"keep").unwrap();
        let live_link = root.join("live_link");
        if create_test_symlink("target.txt", &live_link) {
            assert!(remove_obsolete_path(&live_link));
            assert!(fs::symlink_metadata(&live_link).is_err());
            assert_eq!(fs::read(&target).unwrap(), b"keep");
        }

        let dangling_link = root.join("dangling_link");
        if create_test_symlink("missing.txt", &dangling_link) {
            assert!(remove_obsolete_path(&dangling_link));
            assert!(fs::symlink_metadata(&dangling_link).is_err());
        }

        let dir_link = root.join("dir_link");
        if create_test_symlink("subdir", &dir_link) {
            assert!(remove_obsolete_path(&dir_link));
            assert!(fs::symlink_metadata(&dir_link).is_err());
            assert!(subdir.is_dir());
        }
    }

    #[test]
    fn regular_file_replaces_existing_symlink_without_touching_target() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let sentinel = root.join("sentinel.txt");
        fs::write(&sentinel, b"original").unwrap();

        let link = root.join("game.bin");
        if !create_test_symlink("sentinel.txt", &link) {
            return;
        }

        let file = manifest_file(b"updated");
        let planned = plan_file(root, &root.join("staging"), &file, None, false, false).unwrap();
        assert_eq!(planned.needed.len(), 2);
        assert!(planned.defer_create);
        assert_eq!(fs::read(&sentinel).unwrap(), b"original");
        assert!(fs::symlink_metadata(&planned.path).is_err());
    }

    #[test]
    fn new_single_chunk_file_uses_lazy_create() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let data = b"single chunk payload";
        let file = FileData {
            name: "single.bin".into(),
            name_hash: Default::default(),
            flags: crate::depot::manifest::flags::EXECUTABLE,
            size: data.len() as u64,
            hash: Sha1::digest(data).to_vec().into(),
            link_target: String::new(),
            chunks: vec![ChunkData {
                id: ChunkId(Sha1::digest(data).into()),
                checksum: adler_hash(data),
                offset: 0,
                compressed_len: 0,
                uncompressed_len: data.len() as u32,
            }],
        };
        let planned = plan_file_with_staging(
            root,
            &root.join("staging"),
            &file,
            None,
            false,
            false,
            false,
        )
        .unwrap();
        assert!(planned.lazy_create);
        assert!(!planned.defer_create);
        assert!(!planned.sequential_new);
        assert!(planned.set_executable);
        assert_eq!(planned.needed.len(), 1);
        assert!(!planned.path.exists());
    }

    #[test]
    fn new_multi_chunk_file_marks_sequential() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let file = manifest_file(b"abcdefgh");
        let planned = plan_file_with_staging(
            root,
            &root.join("staging"),
            &file,
            None,
            false,
            false,
            false,
        )
        .unwrap();
        assert!(!planned.lazy_create);
        assert!(planned.defer_create);
        assert!(planned.sequential_new);
        assert_eq!(planned.file_size, 8);
        assert_eq!(planned.needed.len(), 2);
        assert!(!planned.path.exists());
    }

    #[test]
    fn update_from_old_merges_and_clones_contiguous_moved_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let old_bytes: Vec<u8> = (0..(16 * 1024)).map(|i| (i % 251) as u8).collect();
        let mut new_bytes = vec![0xAAu8; 4096];
        new_bytes.extend_from_slice(&old_bytes);
        new_bytes.extend_from_slice(&vec![0xBBu8; 4096]);

        fn chunked_file(data: &[u8]) -> FileData {
            FileData {
                name: "shifted.bin".into(),
                name_hash: Default::default(),
                flags: 0,
                size: data.len() as u64,
                hash: Sha1::digest(data).to_vec().into(),
                link_target: String::new(),
                chunks: data
                    .chunks(4096)
                    .enumerate()
                    .map(|(i, chunk)| ChunkData {
                        id: ChunkId(Sha1::digest(chunk).into()),
                        checksum: adler_hash(chunk),
                        offset: (i * 4096) as u64,
                        compressed_len: 0,
                        uncompressed_len: chunk.len() as u32,
                    })
                    .collect(),
            }
        }

        let old_file = chunked_file(&old_bytes);
        let new_file = chunked_file(&new_bytes);
        fs::write(root.join("shifted.bin"), &old_bytes).unwrap();

        let planned = plan_file_with_staging(
            root,
            &root.join("staging"),
            &new_file,
            Some(&old_file),
            false,
            false,
            false,
        )
        .unwrap();
        let offsets: Vec<u64> = planned.needed.iter().map(|c| c.offset).collect();
        assert_eq!(offsets, vec![0, 4096 + old_bytes.len() as u64]);
        let disk = fs::read(&planned.path).unwrap();
        assert_eq!(disk.len(), new_bytes.len());
        assert_eq!(&disk[4096..4096 + old_bytes.len()], &old_bytes[..]);
    }

    #[test]
    fn large_file_parallel_validation_finds_corrupt_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let chunk_size = 1024 * 1024usize;
        let num_chunks = 33usize;
        let mut data = vec![0x55u8; chunk_size * num_chunks];
        let mut chunks = Vec::with_capacity(num_chunks);
        for i in 0..num_chunks {
            let start = i * chunk_size;
            data[start] = i as u8;
            let slice = &data[start..start + chunk_size];
            chunks.push(ChunkData {
                id: ChunkId(Sha1::digest(slice).into()),
                checksum: adler_hash(slice),
                offset: start as u64,
                compressed_len: 0,
                uncompressed_len: chunk_size as u32,
            });
        }
        let file = FileData {
            name: "big.pak".into(),
            name_hash: Default::default(),
            flags: 0,
            size: data.len() as u64,
            hash: Sha1::digest(&data).to_vec().into(),
            link_target: String::new(),
            chunks,
        };
        // Corrupt chunks 2 and 31.
        data[2 * chunk_size + 10] ^= 0xFF;
        data[31 * chunk_size + 20] ^= 0xFF;
        let path = root.join("big.pak");
        fs::write(&path, &data).unwrap();

        let planned =
            plan_file_with_staging(root, &root.join("staging"), &file, None, true, false, false)
                .unwrap();
        let offsets: Vec<u64> = planned.needed.iter().map(|c| c.offset).collect();
        assert_eq!(
            offsets,
            vec![(2 * chunk_size) as u64, (31 * chunk_size) as u64]
        );
    }
}
