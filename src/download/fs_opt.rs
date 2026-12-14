//! Platform-specific filesystem detection and I/O optimizations for Windows (NTFS/ReFS)
//! and modern Linux filesystems (ext4, XFS, Btrfs, F2FS, OpenZFS, bcachefs).

use std::fs::{File, OpenOptions};
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FsKind {
    Ntfs,
    ReFs,
    Ext4,
    Xfs,
    Btrfs,
    F2fs,
    Zfs,
    Bcachefs,
    Tmpfs,
    Other,
}

impl FsKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ntfs => "NTFS",
            Self::ReFs => "ReFS",
            Self::Ext4 => "ext4",
            Self::Xfs => "XFS",
            Self::Btrfs => "Btrfs",
            Self::F2fs => "F2FS",
            Self::Zfs => "ZFS",
            Self::Bcachefs => "bcachefs",
            Self::Tmpfs => "tmpfs",
            Self::Other => "unknown",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct VolumeInfo {
    pub fs_kind: FsKind,
    pub cluster_size: u64,
    pub supports_reflink: bool,
    pub supports_sparse: bool,
    pub supports_fallocate: bool,
}

impl Default for VolumeInfo {
    fn default() -> Self {
        Self {
            fs_kind: FsKind::Other,
            cluster_size: 4096,
            supports_reflink: false,
            supports_sparse: false,
            supports_fallocate: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct CopyOutcome {
    pub eof: bool,
    pub cloned_bytes: u64,
}

/// Find the deepest existing ancestor directory (falling back to `.` for bare relative paths).
fn existing_probe_dir(dir: &Path) -> &Path {
    let mut cur = dir;
    while !cur.exists() {
        let Some(parent) = cur.parent() else {
            return Path::new(".");
        };
        if parent.as_os_str().is_empty() {
            return Path::new(".");
        }
        cur = parent;
    }
    if cur.as_os_str().is_empty() {
        Path::new(".")
    } else {
        cur
    }
}

impl VolumeInfo {
    /// Probe the filesystem type, cluster size, and cloning/allocation capabilities at `dir`.
    pub fn probe(dir: &Path) -> VolumeInfo {
        probe_impl(existing_probe_dir(dir))
    }
}

/// Query free disk bytes available to the current user on the volume containing `dir`.
pub fn available_disk_space(dir: &Path) -> Option<u64> {
    available_disk_space_impl(existing_probe_dir(dir))
}

#[cfg(unix)]
pub(crate) fn read_exact_at(
    f: &File,
    mut offset: u64,
    mut buf: &mut [u8],
) -> std::io::Result<bool> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        let n = f.read_at(buf, offset)?;
        if n == 0 {
            return Ok(false);
        }
        buf = &mut buf[n..];
        offset += n as u64;
    }
    Ok(true)
}

#[cfg(windows)]
pub(crate) fn read_exact_at(
    f: &File,
    mut offset: u64,
    mut buf: &mut [u8],
) -> std::io::Result<bool> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = f.seek_read(buf, offset)?;
        if n == 0 {
            return Ok(false);
        }
        buf = &mut buf[n..];
        offset += n as u64;
    }
    Ok(true)
}

#[cfg(unix)]
pub(crate) fn write_all_at(f: &File, data: &[u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    f.write_all_at(data, offset)
}

#[cfg(windows)]
pub(crate) fn write_all_at(f: &File, mut data: &[u8], mut offset: u64) -> std::io::Result<()> {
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

fn copy_range_userspace(
    src: &File,
    mut src_off: u64,
    dst: &File,
    mut dst_off: u64,
    mut remaining: u64,
    buf: &mut Vec<u8>,
) -> std::io::Result<CopyOutcome> {
    const MAX_SLICE: u64 = 1024 * 1024;
    while remaining > 0 {
        let take = remaining.min(MAX_SLICE) as usize;
        if buf.len() < take {
            buf.resize(take, 0);
        }
        let slice = &mut buf[..take];
        if !read_exact_at(src, src_off, slice)? {
            return Ok(CopyOutcome {
                eof: true,
                cloned_bytes: 0,
            });
        }
        write_all_at(dst, slice, dst_off)?;
        src_off += take as u64;
        dst_off += take as u64;
        remaining -= take as u64;
    }
    Ok(CopyOutcome::default())
}

// ---------------------------------------------------------------------------
// Windows (NTFS / ReFS)
// ---------------------------------------------------------------------------

#[cfg(windows)]
mod imp {
    use super::*;
    use std::ffi::c_void;
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;

    use windows_sys::Win32::Foundation::HANDLE;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_RANDOM_ACCESS, FILE_FLAG_SEQUENTIAL_SCAN,
        GetDiskFreeSpaceExW, GetDiskFreeSpaceW, GetVolumeInformationByHandleW, GetVolumePathNameW,
    };
    use windows_sys::Win32::System::IO::DeviceIoControl;
    use windows_sys::Win32::System::Ioctl::{
        DUPLICATE_EXTENTS_DATA, FILE_SET_SPARSE_BUFFER, FSCTL_DUPLICATE_EXTENTS_TO_FILE,
        FSCTL_SET_SPARSE,
    };
    use windows_sys::Win32::System::SystemServices::{
        FILE_SUPPORTS_BLOCK_REFCOUNTING, FILE_SUPPORTS_SPARSE_FILES,
    };

    fn to_wide(path: &Path) -> Vec<u16> {
        path.as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect()
    }

    pub fn probe_impl(dir: &Path) -> VolumeInfo {
        let mut info = VolumeInfo::default();
        let Ok(dir_handle) = OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(dir)
        else {
            return info;
        };

        let mut fs_name = [0u16; 64];
        let mut fs_flags = 0u32;
        let ok = unsafe {
            GetVolumeInformationByHandleW(
                dir_handle.as_raw_handle() as HANDLE,
                std::ptr::null_mut(),
                0,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &mut fs_flags,
                fs_name.as_mut_ptr(),
                fs_name.len() as u32,
            )
        };
        if ok != 0 {
            let end = fs_name
                .iter()
                .position(|&c| c == 0)
                .unwrap_or(fs_name.len());
            let name = String::from_utf16_lossy(&fs_name[..end]);
            info.fs_kind = match name.as_str() {
                "ReFS" => FsKind::ReFs,
                "NTFS" => FsKind::Ntfs,
                _ => FsKind::Other,
            };
            info.supports_reflink = (fs_flags & FILE_SUPPORTS_BLOCK_REFCOUNTING) != 0;
            info.supports_sparse = (fs_flags & FILE_SUPPORTS_SPARSE_FILES) != 0;
        }

        let wide_dir = to_wide(dir);
        let mut root_buf = [0u16; 512];
        let ok_root = unsafe {
            GetVolumePathNameW(
                wide_dir.as_ptr(),
                root_buf.as_mut_ptr(),
                root_buf.len() as u32,
            )
        };
        if ok_root != 0 {
            let mut sectors_per_cluster = 0u32;
            let mut bytes_per_sector = 0u32;
            let mut free_clusters = 0u32;
            let mut total_clusters = 0u32;
            let ok_space = unsafe {
                GetDiskFreeSpaceW(
                    root_buf.as_ptr(),
                    &mut sectors_per_cluster,
                    &mut bytes_per_sector,
                    &mut free_clusters,
                    &mut total_clusters,
                )
            };
            if ok_space != 0 {
                let cluster = u64::from(sectors_per_cluster) * u64::from(bytes_per_sector);
                if cluster > 0 {
                    info.cluster_size = cluster;
                }
            }
        }
        info
    }

    pub fn available_disk_space_impl(dir: &Path) -> Option<u64> {
        let wide_dir = to_wide(dir);
        let mut avail = 0u64;
        let ok = unsafe {
            GetDiskFreeSpaceExW(
                wide_dir.as_ptr(),
                &mut avail,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        (ok != 0).then_some(avail)
    }

    pub fn open_for_sequential_read(path: &Path) -> std::io::Result<File> {
        OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_SEQUENTIAL_SCAN)
            .open(path)
    }

    pub fn advise_dontneed(_file: &File, _offset: u64, _len: u64) {}

    pub fn create_single_shot(path: &Path) -> std::io::Result<File> {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .custom_flags(FILE_FLAG_SEQUENTIAL_SCAN)
            .open(path)
    }

    pub fn create_preallocated(
        path: &Path,
        size: u64,
        sequential: bool,
        _vol: VolumeInfo,
    ) -> std::io::Result<File> {
        let flags = if sequential {
            FILE_FLAG_SEQUENTIAL_SCAN
        } else {
            FILE_FLAG_RANDOM_ACCESS
        };
        let f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .custom_flags(flags)
            .open(path)?;
        f.set_len(size)?;
        Ok(f)
    }

    pub fn open_for_write(path: &Path, sequential: bool) -> std::io::Result<File> {
        let flags = if sequential {
            FILE_FLAG_SEQUENTIAL_SCAN
        } else {
            FILE_FLAG_RANDOM_ACCESS
        };
        OpenOptions::new()
            .write(true)
            .custom_flags(flags)
            .open(path)
    }

    pub fn set_sparse(file: &File, sparse: bool) -> bool {
        let buf = FILE_SET_SPARSE_BUFFER { SetSparse: sparse };
        let mut returned = 0u32;
        let ok = unsafe {
            DeviceIoControl(
                file.as_raw_handle() as HANDLE,
                FSCTL_SET_SPARSE,
                (&buf as *const FILE_SET_SPARSE_BUFFER).cast::<c_void>(),
                std::mem::size_of::<FILE_SET_SPARSE_BUFFER>() as u32,
                std::ptr::null_mut(),
                0,
                &mut returned,
                std::ptr::null_mut(),
            )
        };
        ok != 0
    }

    fn duplicate_extents_chunk(
        src: &File,
        src_off: u64,
        dst: &File,
        dst_off: u64,
        len: u64,
    ) -> bool {
        let data = DUPLICATE_EXTENTS_DATA {
            FileHandle: src.as_raw_handle() as HANDLE,
            SourceFileOffset: src_off as i64,
            TargetFileOffset: dst_off as i64,
            ByteCount: len as i64,
        };
        let mut returned = 0u32;
        let ok = unsafe {
            DeviceIoControl(
                dst.as_raw_handle() as HANDLE,
                FSCTL_DUPLICATE_EXTENTS_TO_FILE,
                (&data as *const DUPLICATE_EXTENTS_DATA).cast::<c_void>(),
                std::mem::size_of::<DUPLICATE_EXTENTS_DATA>() as u32,
                std::ptr::null_mut(),
                0,
                &mut returned,
                std::ptr::null_mut(),
            )
        };
        ok != 0
    }

    pub fn clone_or_copy_range(
        src: &File,
        src_off: u64,
        dst: &File,
        dst_off: u64,
        len: u64,
        vol: VolumeInfo,
        buf: &mut Vec<u8>,
    ) -> std::io::Result<CopyOutcome> {
        const MAX_EXTENT_CHUNK: u64 = 2 * 1024 * 1024 * 1024;
        let cluster = vol.cluster_size;
        if vol.supports_reflink
            && cluster > 0
            && cluster.is_power_of_two()
            && len >= cluster
            && (src_off % cluster) == (dst_off % cluster)
        {
            let mask = cluster - 1;
            let rem = src_off & mask;
            let head = if rem == 0 {
                0
            } else {
                (cluster - rem).min(len)
            };
            let mut cloned_bytes = 0u64;

            if head > 0 {
                let res = copy_range_userspace(src, src_off, dst, dst_off, head, buf)?;
                if res.eof {
                    return Ok(CopyOutcome {
                        eof: true,
                        cloned_bytes,
                    });
                }
            }

            let aligned_total = (len - head) & !mask;
            let mut cur = head;
            let max_chunk = (MAX_EXTENT_CHUNK & !mask).max(cluster);
            while cur < head + aligned_total {
                let chunk = (head + aligned_total - cur).min(max_chunk);
                if duplicate_extents_chunk(src, src_off + cur, dst, dst_off + cur, chunk) {
                    cloned_bytes += chunk;
                } else {
                    let res =
                        copy_range_userspace(src, src_off + cur, dst, dst_off + cur, chunk, buf)?;
                    if res.eof {
                        return Ok(CopyOutcome {
                            eof: true,
                            cloned_bytes,
                        });
                    }
                }
                cur += chunk;
            }

            let tail = len - head - aligned_total;
            if tail > 0 {
                let res = copy_range_userspace(
                    src,
                    src_off + head + aligned_total,
                    dst,
                    dst_off + head + aligned_total,
                    tail,
                    buf,
                )?;
                if res.eof {
                    return Ok(CopyOutcome {
                        eof: true,
                        cloned_bytes,
                    });
                }
            }

            return Ok(CopyOutcome {
                eof: false,
                cloned_bytes,
            });
        }

        copy_range_userspace(src, src_off, dst, dst_off, len, buf)
    }
}

// ---------------------------------------------------------------------------
// Linux (ext4 / XFS / Btrfs / F2FS / OpenZFS / bcachefs / tmpfs)
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
#[allow(clippy::unnecessary_cast)]
mod imp {
    use super::*;
    use std::os::unix::io::AsRawFd;

    const ZFS_SUPER_MAGIC: u64 = 0x2FC1_2FC1;
    const BCACHEFS_SUPER_MAGIC: u64 = 0xCA45_1A4E;

    #[cfg(any(target_env = "musl", target_env = "ohos"))]
    type CopyOff = libc::off_t;
    #[cfg(not(any(target_env = "musl", target_env = "ohos")))]
    type CopyOff = libc::off64_t;

    pub fn probe_impl(dir: &Path) -> VolumeInfo {
        let mut info = VolumeInfo::default();
        let Ok(f) = File::open(dir) else {
            return info;
        };
        let mut st: libc::statfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstatfs(f.as_raw_fd(), &mut st) } != 0 {
            return info;
        }
        info.cluster_size = (st.f_bsize as u64).max(4096);
        let magic = st.f_type as u64;
        if magic == libc::EXT4_SUPER_MAGIC as u64 {
            info.fs_kind = FsKind::Ext4;
            info.supports_fallocate = true;
        } else if magic == libc::XFS_SUPER_MAGIC as u64 {
            info.fs_kind = FsKind::Xfs;
            info.supports_reflink = true;
            info.supports_fallocate = true;
        } else if magic == libc::BTRFS_SUPER_MAGIC as u64 {
            info.fs_kind = FsKind::Btrfs;
            info.supports_reflink = true;
            // Avoid fallocate on Btrfs so transparent compression (e.g. compress=zstd) is preserved.
            info.supports_fallocate = false;
        } else if magic == libc::F2FS_SUPER_MAGIC as u64 {
            info.fs_kind = FsKind::F2fs;
            info.supports_fallocate = true;
        } else if magic == ZFS_SUPER_MAGIC {
            info.fs_kind = FsKind::Zfs;
            info.supports_reflink = true;
            info.supports_fallocate = false;
        } else if magic == BCACHEFS_SUPER_MAGIC {
            info.fs_kind = FsKind::Bcachefs;
            info.supports_reflink = true;
            info.supports_fallocate = false;
        } else if magic == libc::TMPFS_MAGIC as u64 {
            info.fs_kind = FsKind::Tmpfs;
            info.supports_fallocate = true;
        } else {
            info.fs_kind = FsKind::Other;
            info.supports_fallocate = true;
        }
        info
    }

    pub fn available_disk_space_impl(dir: &Path) -> Option<u64> {
        let f = File::open(dir).ok()?;
        let mut vfs: libc::statvfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstatvfs(f.as_raw_fd(), &mut vfs) } != 0 {
            return None;
        }
        Some((vfs.f_bavail as u64).saturating_mul(vfs.f_frsize as u64))
    }

    fn fadvise(file: &File, offset: u64, len: u64, advise: libc::c_int) {
        if let (Ok(off), Ok(l)) = (libc::off_t::try_from(offset), libc::off_t::try_from(len)) {
            unsafe {
                let _ = libc::posix_fadvise(file.as_raw_fd(), off, l, advise);
            }
        }
    }

    pub fn open_for_sequential_read(path: &Path) -> std::io::Result<File> {
        let f = File::open(path)?;
        fadvise(&f, 0, 0, libc::POSIX_FADV_SEQUENTIAL);
        Ok(f)
    }

    pub fn advise_dontneed(file: &File, offset: u64, len: u64) {
        fadvise(file, offset, len, libc::POSIX_FADV_DONTNEED);
    }

    pub fn create_single_shot(path: &Path) -> std::io::Result<File> {
        File::create(path)
    }

    pub fn create_preallocated(
        path: &Path,
        size: u64,
        sequential: bool,
        vol: VolumeInfo,
    ) -> std::io::Result<File> {
        let f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;

        let mut allocated = false;
        if vol.supports_fallocate
            && size >= 64 * 1024
            && let Ok(len) = libc::off_t::try_from(size)
        {
            let rc = unsafe { libc::fallocate(f.as_raw_fd(), 0, 0, len) };
            if rc == 0 {
                allocated = true;
            } else {
                let err = std::io::Error::last_os_error();
                if !matches!(
                    err.raw_os_error(),
                    Some(libc::EOPNOTSUPP | libc::ENOSYS | libc::EINVAL)
                ) {
                    return Err(err);
                }
            }
        }
        if !allocated {
            f.set_len(size)?;
        }
        if !sequential {
            fadvise(&f, 0, 0, libc::POSIX_FADV_RANDOM);
        }
        Ok(f)
    }

    pub fn open_for_write(path: &Path, sequential: bool) -> std::io::Result<File> {
        let f = OpenOptions::new().write(true).open(path)?;
        if !sequential {
            fadvise(&f, 0, 0, libc::POSIX_FADV_RANDOM);
        }
        Ok(f)
    }

    pub fn set_sparse(_file: &File, _sparse: bool) -> bool {
        false
    }

    pub fn clone_or_copy_range(
        src: &File,
        src_off: u64,
        dst: &File,
        dst_off: u64,
        len: u64,
        _vol: VolumeInfo,
        buf: &mut Vec<u8>,
    ) -> std::io::Result<CopyOutcome> {
        let (Ok(mut off_in), Ok(mut off_out)) =
            (CopyOff::try_from(src_off), CopyOff::try_from(dst_off))
        else {
            return copy_range_userspace(src, src_off, dst, dst_off, len, buf);
        };

        let mut remaining = len;
        let mut cloned_bytes = 0u64;
        while remaining > 0 {
            let chunk = usize::try_from(remaining).unwrap_or(usize::MAX);
            let n = unsafe {
                libc::copy_file_range(
                    src.as_raw_fd(),
                    &mut off_in,
                    dst.as_raw_fd(),
                    &mut off_out,
                    chunk,
                    0,
                )
            };
            if n < 0 {
                let err = std::io::Error::last_os_error();
                match err.raw_os_error() {
                    Some(libc::EINTR) => continue,
                    Some(
                        libc::ENOSYS | libc::EXDEV | libc::EOPNOTSUPP | libc::EINVAL | libc::EPERM,
                    ) => {
                        let res = copy_range_userspace(
                            src,
                            off_in as u64,
                            dst,
                            off_out as u64,
                            remaining,
                            buf,
                        )?;
                        return Ok(CopyOutcome {
                            eof: res.eof,
                            cloned_bytes,
                        });
                    }
                    _ => return Err(err),
                }
            }
            if n == 0 {
                return Ok(CopyOutcome {
                    eof: true,
                    cloned_bytes,
                });
            }
            let copied = n as u64;
            cloned_bytes += copied;
            remaining -= copied;
        }

        Ok(CopyOutcome {
            eof: false,
            cloned_bytes,
        })
    }
}

// ---------------------------------------------------------------------------
// Other Unix (macOS / BSD) & fallback platforms
// ---------------------------------------------------------------------------

#[cfg(not(any(windows, target_os = "linux")))]
mod imp {
    use super::*;

    pub fn probe_impl(_dir: &Path) -> VolumeInfo {
        VolumeInfo::default()
    }

    #[cfg(unix)]
    #[allow(clippy::unnecessary_cast)]
    pub fn available_disk_space_impl(dir: &Path) -> Option<u64> {
        use std::os::unix::io::AsRawFd;
        let f = File::open(dir).ok()?;
        let mut vfs: libc::statvfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstatvfs(f.as_raw_fd(), &mut vfs) } != 0 {
            return None;
        }
        Some((vfs.f_bavail as u64).saturating_mul(vfs.f_frsize as u64))
    }

    #[cfg(not(unix))]
    pub fn available_disk_space_impl(_dir: &Path) -> Option<u64> {
        None
    }

    pub fn open_for_sequential_read(path: &Path) -> std::io::Result<File> {
        File::open(path)
    }

    pub fn advise_dontneed(_file: &File, _offset: u64, _len: u64) {}

    pub fn create_single_shot(path: &Path) -> std::io::Result<File> {
        File::create(path)
    }

    pub fn create_preallocated(
        path: &Path,
        size: u64,
        _sequential: bool,
        _vol: VolumeInfo,
    ) -> std::io::Result<File> {
        let f = File::create(path)?;
        f.set_len(size)?;
        Ok(f)
    }

    pub fn open_for_write(path: &Path, _sequential: bool) -> std::io::Result<File> {
        OpenOptions::new().write(true).open(path)
    }

    pub fn set_sparse(_file: &File, _sparse: bool) -> bool {
        false
    }

    pub fn clone_or_copy_range(
        src: &File,
        src_off: u64,
        dst: &File,
        dst_off: u64,
        len: u64,
        _vol: VolumeInfo,
        buf: &mut Vec<u8>,
    ) -> std::io::Result<CopyOutcome> {
        copy_range_userspace(src, src_off, dst, dst_off, len, buf)
    }
}

use imp::{
    available_disk_space_impl, clone_or_copy_range as clone_or_copy_range_impl,
    create_preallocated as create_preallocated_impl, create_single_shot as create_single_shot_impl,
    open_for_sequential_read as open_for_sequential_read_impl,
    open_for_write as open_for_write_impl, probe_impl, set_sparse as set_sparse_impl,
};

pub fn open_for_sequential_read(path: &Path) -> std::io::Result<File> {
    open_for_sequential_read_impl(path)
}

pub fn advise_dontneed(file: &File, offset: u64, len: u64) {
    imp::advise_dontneed(file, offset, len);
}

pub fn create_single_shot(path: &Path) -> std::io::Result<File> {
    create_single_shot_impl(path)
}

pub fn create_preallocated(
    path: &Path,
    size: u64,
    sequential: bool,
    vol: VolumeInfo,
) -> std::io::Result<File> {
    create_preallocated_impl(path, size, sequential, vol)
}

pub fn open_for_write(path: &Path, sequential: bool) -> std::io::Result<File> {
    open_for_write_impl(path, sequential)
}

pub fn set_sparse(file: &File, sparse: bool) -> bool {
    set_sparse_impl(file, sparse)
}

pub fn clone_or_copy_range(
    src: &File,
    src_off: u64,
    dst: &File,
    dst_off: u64,
    len: u64,
    vol: VolumeInfo,
    buf: &mut Vec<u8>,
) -> std::io::Result<CopyOutcome> {
    clone_or_copy_range_impl(src, src_off, dst, dst_off, len, vol, buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn probe_and_disk_space_succeed_on_tempdir() {
        let dir = tempfile::tempdir().unwrap();
        let info = VolumeInfo::probe(dir.path());
        assert!(info.cluster_size >= 512);
        let missing_sub = dir.path().join("not_created_yet/nested");
        let info2 = VolumeInfo::probe(&missing_sub);
        assert_eq!(info.fs_kind, info2.fs_kind);
        let free = available_disk_space(dir.path()).unwrap();
        assert!(free > 0);
    }

    #[test]
    fn create_preallocated_sets_expected_size() {
        let dir = tempfile::tempdir().unwrap();
        let vol = VolumeInfo::probe(dir.path());
        let p = dir.path().join("prealloc.bin");
        let f = create_preallocated(&p, 128 * 1024, true, vol).unwrap();
        drop(f);
        assert_eq!(fs::metadata(&p).unwrap().len(), 128 * 1024);
    }

    #[test]
    fn clone_or_copy_range_handles_aligned_and_unaligned_spans() {
        let dir = tempfile::tempdir().unwrap();
        let vol = VolumeInfo::probe(dir.path());
        let src_path = dir.path().join("src.bin");
        let dst_path = dir.path().join("dst.bin");
        let payload: Vec<u8> = (0..(192 * 1024)).map(|i| (i % 251) as u8).collect();
        fs::write(&src_path, &payload).unwrap();

        let src = open_for_sequential_read(&src_path).unwrap();
        let dst = create_preallocated(&dst_path, payload.len() as u64, true, vol).unwrap();
        let mut buf = Vec::new();

        // Copy an unaligned prefix, an aligned middle, and an unaligned suffix.
        let r1 = clone_or_copy_range(&src, 123, &dst, 123, 70_000, vol, &mut buf).unwrap();
        assert!(!r1.eof);
        let r2 = clone_or_copy_range(&src, 0, &dst, 0, 123, vol, &mut buf).unwrap();
        assert!(!r2.eof);
        let tail_off = 123 + 70_000;
        let r3 = clone_or_copy_range(
            &src,
            tail_off,
            &dst,
            tail_off,
            payload.len() as u64 - tail_off,
            vol,
            &mut buf,
        )
        .unwrap();
        assert!(!r3.eof);
        drop(dst);
        assert_eq!(fs::read(&dst_path).unwrap(), payload);
    }

    #[cfg(windows)]
    #[test]
    fn windows_sparse_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let vol = VolumeInfo::probe(dir.path());
        if !vol.supports_sparse {
            return;
        }
        let p = dir.path().join("sparse.bin");
        let f = create_preallocated(&p, 256 * 1024, true, vol).unwrap();
        assert!(set_sparse(&f, true));
        write_all_at(&f, b"TAIL", 128 * 1024).unwrap();
        write_all_at(&f, b"HEAD", 0).unwrap();
        assert!(set_sparse(&f, false));
        drop(f);
        let got = fs::read(&p).unwrap();
        assert_eq!(got.len(), 256 * 1024);
        assert_eq!(&got[..4], b"HEAD");
        assert_eq!(&got[128 * 1024..128 * 1024 + 4], b"TAIL");
    }
}
