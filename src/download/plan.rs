//! Per-file planning before downloading: pre-allocation, validation of existing files and
//! delta reuse of chunks from the previously installed manifest.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::depot::chunk::adler_hash;
use crate::depot::manifest::{ChunkData, ChunkId, FileData};
use crate::error::{Error, Result};

pub struct PlannedFile {
    pub path: PathBuf,
    pub needed: Vec<ChunkData>,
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
        buf.clear();
        if buf.capacity() > MAX_RETAINED_VERIFY_BUF {
            buf.shrink_to(TRIMMED_VERIFY_BUF);
        }
        res
    })
}

fn read_exact_at(f: &mut File, offset: u64, buf: &mut [u8]) -> std::io::Result<bool> {
    f.seek(SeekFrom::Start(offset))?;
    let mut read = 0;
    while read < buf.len() {
        let n = f.read(&mut buf[read..])?;
        if n == 0 {
            return Ok(false);
        }
        read += n;
    }
    Ok(true)
}

fn chunk_matches(f: &mut File, offset: u64, len: u32, checksum: u32, buf: &mut Vec<u8>) -> std::io::Result<bool> {
    buf.resize(len as usize, 0);
    if !read_exact_at(f, offset, buf)? {
        return Ok(false);
    }
    Ok(adler_hash(buf) == checksum)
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
    let new = if exec { mode | ((mode & 0o444) >> 2) } else { mode & !0o111 };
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
        eprintln!("Warning: skipping symlink {} with empty target.", final_path.display());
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
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied || e.raw_os_error() == Some(1314) => {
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

/// Decide which chunks of `file` must be downloaded, preparing the target file on disk.
pub fn plan_file(
    install_dir: &Path,
    staging_dir: &Path,
    file: &FileData,
    old: Option<&FileData>,
    verify_all: bool,
    verbose: bool,
) -> Result<PlannedFile> {
    let final_path = join_manifest_path(install_dir, &file.name);
    let staging_path = join_manifest_path(staging_dir, &file.name);

    // May still exist if a previous run exited before cleanup.
    if staging_path.exists() {
        let _ = fs::remove_file(&staging_path);
    }

    if file.is_symlink() {
        create_symlink(&final_path, &file.link_target)?;
        return Ok(PlannedFile { path: final_path, needed: Vec::new() });
    }

    // If a previous manifest placed a symlink here, remove it so we don't follow it when writing.
    if fs::symlink_metadata(&final_path).is_ok_and(|m| m.file_type().is_symlink()) {
        remove_symlink_path(&final_path)?;
    }

    let existed = final_path.exists();
    let needed: Vec<ChunkData> = if !existed {
        let f = File::create(&final_path).map_err(|e| alloc_err(&final_path, e))?;
        f.set_len(file.size).map_err(|e| alloc_err(&final_path, e))?;
        file.chunks.clone()
    } else {
        if verbose && (verify_all || old.is_none()) {
            println!("Validating {}", final_path.display());
        }
        match old {
            Some(prev) if prev.hash != file.hash => {
                update_from_old(&final_path, &staging_path, file, prev)?
            }
            Some(_) if !verify_all => Vec::new(),
            _ => validate_in_place(&final_path, file)?,
        }
    };

    let exec = file.is_executable();
    let old_exec = old.is_some_and(|o| o.is_executable());
    if exec && (!existed || !old_exec) {
        let _ = set_executable(&final_path, true);
    } else if !exec && old_exec {
        let _ = set_executable(&final_path, false);
    }

    Ok(PlannedFile { path: final_path, needed })
}

/// Check each target offset, not just each chunk ID: identical chunks can occur more than once.
fn validate_in_place(path: &Path, file: &FileData) -> Result<Vec<ChunkData>> {
    let mut f = File::open(path)?;
    if f.metadata()?.len() != file.size {
        OpenOptions::new()
            .write(true)
            .open(path)?
            .set_len(file.size)
            .map_err(|e| alloc_err(path, e))?;
    }
    let mut chunks: Vec<&ChunkData> = file.chunks.iter().collect();
    chunks.sort_by_key(|c| c.offset);
    let mut needed = Vec::new();
    with_verify_buf(|buf| -> Result<()> {
        for c in chunks {
            if !chunk_matches(&mut f, c.offset, c.uncompressed_len, c.checksum, buf)? {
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
        let mut f = File::open(final_path)?;
        with_verify_buf(|buf| -> Result<()> {
            for (o, n) in matches {
                if chunk_matches(&mut f, o.offset, o.uncompressed_len, o.checksum, buf)? {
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
        let f = OpenOptions::new().write(true).open(final_path)?;
        f.set_len(file.size)
            .map_err(|e| Error::other(format!("Failed to resize file to expected size {}: {e}", final_path.display())))?;
        return Ok(needed);
    }

    // Chunks moved: rebuild the file from a staged copy of the old one.
    if let Some(parent) = staging_path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::rename(final_path, staging_path)?;
    {
        let mut src = File::open(staging_path)?;
        let mut dst = File::create(final_path)?;
        dst.set_len(file.size)
            .map_err(|e| Error::other(format!("Failed to resize file to expected size {}: {e}", final_path.display())))?;
        with_verify_buf(|buf| -> Result<()> {
            for (o, n) in copies {
                buf.resize(o.uncompressed_len as usize, 0);
                if !read_exact_at(&mut src, o.offset, buf)? {
                    needed.push(n.clone());
                    continue;
                }
                dst.seek(SeekFrom::Start(n.offset))?;
                dst.write_all(buf)?;
            }
            Ok(())
        })?;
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

    fn create_test_symlink(target: &str, link: &Path) -> bool {
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(target, link).unwrap();
            true
        }
        #[cfg(windows)]
        {
            let is_dir = link.parent().map(|p| p.join(target)).is_some_and(|p| p.is_dir());
            let res = if is_dir {
                std::os::windows::fs::symlink_dir(target, link)
            } else {
                std::os::windows::fs::symlink_file(target, link)
            };
            match res {
                Ok(()) => true,
                Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied || e.raw_os_error() == Some(1314) => false,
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
        assert!(fs::symlink_metadata(&planned.path).unwrap().file_type().is_symlink());
        if fs::symlink_metadata(&planned.path).is_ok_and(|m| m.file_type().is_symlink()) {
            assert_eq!(fs::read_link(&planned.path).unwrap(), Path::new("libfoo.so.1"));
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
        assert_eq!(fs::read(&sentinel).unwrap(), b"original");
        assert!(fs::symlink_metadata(&planned.path).unwrap().file_type().is_file());
    }
}
