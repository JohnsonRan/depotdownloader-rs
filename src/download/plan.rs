//! Per-file planning before downloading: pre-allocation, validation of existing files and
//! delta reuse of chunks from the previously installed manifest.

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

    #[cfg(unix)]
    if !file.link_target.is_empty() {
        let target = file.link_target.replace('\\', "/");
        if let Ok(existing) = fs::read_link(&final_path) {
            if existing == Path::new(&target) {
                return Ok(PlannedFile { path: final_path, needed: Vec::new() });
            }
        }
        let _ = fs::remove_file(&final_path);
        std::os::unix::fs::symlink(&target, &final_path)?;
        return Ok(PlannedFile { path: final_path, needed: Vec::new() });
    }

    let existed = final_path.exists();
    let needed: Vec<ChunkData> = if !existed {
        let f = File::create(&final_path).map_err(|e| alloc_err(&final_path, e))?;
        f.set_len(file.size).map_err(|e| alloc_err(&final_path, e))?;
        file.chunks.clone()
    } else if let Some(old) = old {
        let hash_matches = old.hash == file.hash;
        if hash_matches && !verify_all {
            Vec::new()
        } else {
            if verify_all && verbose {
                println!("Validating {}", final_path.display());
            }
            update_from_old(&final_path, &staging_path, file, old, hash_matches)?
        }
    } else {
        // No old manifest entry for this file: validate what is on disk.
        let mut f = OpenOptions::new().read(true).write(true).open(&final_path)?;
        if f.metadata()?.len() != file.size {
            f.set_len(file.size).map_err(|e| alloc_err(&final_path, e))?;
        }
        if verbose {
            println!("Validating {}", final_path.display());
        }
        let mut chunks: Vec<&ChunkData> = file.chunks.iter().collect();
        chunks.sort_by_key(|c| c.offset);
        let mut buf = Vec::new();
        let mut needed = Vec::new();
        for c in chunks {
            if !chunk_matches(&mut f, c.offset, c.uncompressed_len, c.checksum, &mut buf)? {
                needed.push(c.clone());
            }
        }
        needed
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

/// Reuse chunks shared with the old version of the file, returning the chunks to download.
fn update_from_old(final_path: &Path, staging_path: &Path, file: &FileData, old: &FileData, hash_matches: bool) -> Result<Vec<ChunkData>> {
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
        let mut buf = Vec::new();
        for (o, n) in matches {
            if chunk_matches(&mut f, o.offset, o.uncompressed_len, o.checksum, &mut buf)? {
                copies.push((o, n));
            } else {
                needed.push(n.clone());
            }
        }
    }

    if hash_matches && needed.is_empty() {
        return Ok(needed);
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
        let mut buf = Vec::new();
        for (o, n) in copies {
            buf.resize(o.uncompressed_len as usize, 0);
            if !read_exact_at(&mut src, o.offset, &mut buf)? {
                needed.push(n.clone());
                continue;
            }
            dst.seek(SeekFrom::Start(n.offset))?;
            dst.write_all(&buf)?;
        }
    }
    fs::remove_file(staging_path)?;
    Ok(needed)
}
