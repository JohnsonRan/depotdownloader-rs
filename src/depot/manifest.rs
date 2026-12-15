//! Depot manifests: parsing the CDN/SteamKit binary format, filename decryption and
//! serialization in the same layout SteamKit2 writes (`{depot}_{manifest}.manifest`).

use std::fs;
use std::io::Write;
use std::path::Path;

use base64::Engine;
use bytes::Bytes;
use prost::Message;
use rayon::prelude::*;
use sha1::{Digest, Sha1};

use super::crypto::{DepotCipher, DepotKey};
use crate::error::{Error, Result};
use crate::proto::{
    ContentManifestMetadata, ContentManifestPayload, ContentManifestSignature,
    content_manifest_payload::{FileMapping, file_mapping::ChunkData as ProtoChunk},
};

const PAYLOAD_MAGIC: u32 = 0x71F6_17D0;
const METADATA_MAGIC: u32 = 0x1F48_12BE;
const SIGNATURE_MAGIC: u32 = 0x1B81_B817;
const END_MAGIC: u32 = 0x32C4_15AB;
const LEGACY_V4_MAGIC: u32 = 0x1634_9781;

pub mod flags {
    pub const USER_CONFIG: u32 = 1;
    pub const READ_ONLY: u32 = 8;
    pub const HIDDEN: u32 = 16;
    pub const EXECUTABLE: u32 = 32;
    pub const DIRECTORY: u32 = 64;
    pub const INSTALL_SCRIPT: u32 = 256;
    pub const SYMLINK: u32 = 512;
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ChunkId(pub [u8; 20]);

impl ChunkId {
    pub fn from_slice(b: &[u8]) -> Result<Self> {
        let arr: [u8; 20] = b
            .try_into()
            .map_err(|_| Error::Corrupt(format!("chunk id has {} bytes, expected 20", b.len())))?;
        Ok(ChunkId(arr))
    }

    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }
}

impl std::fmt::Debug for ChunkId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_hex())
    }
}

#[derive(Clone, Debug)]
pub struct ChunkData {
    pub id: ChunkId,
    pub checksum: u32,
    pub offset: u64,
    pub compressed_len: u32,
    pub uncompressed_len: u32,
}

#[derive(Clone, Debug)]
pub struct FileData {
    /// Relative path using `/` as separator.
    pub name: String,
    pub name_hash: Bytes,
    pub flags: u32,
    pub size: u64,
    pub hash: Bytes,
    pub link_target: String,
    pub chunks: Vec<ChunkData>,
}

impl FileData {
    pub fn is_dir(&self) -> bool {
        self.flags & flags::DIRECTORY != 0
    }
    pub fn is_executable(&self) -> bool {
        self.flags & flags::EXECUTABLE != 0
    }
    pub fn is_symlink(&self) -> bool {
        self.flags & flags::SYMLINK != 0 || !self.link_target.is_empty()
    }
}

#[derive(Clone, Debug, Default)]
pub struct DepotManifest {
    pub depot_id: u32,
    pub manifest_id: u64,
    pub creation_time: u32,
    pub filenames_encrypted: bool,
    pub total_uncompressed: u64,
    pub total_compressed: u64,
    pub encrypted_crc: u32,
    pub files: Vec<FileData>,
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes(b.try_into().unwrap()))
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos + n > self.buf.len() {
            return Err(Error::Corrupt("unexpected end of manifest".into()));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
}

fn normalize_name(name: &str) -> String {
    name.replace('\\', "/")
}

impl DepotManifest {
    /// Parse a manifest downloaded from the CDN (a zip archive with one entry).
    pub fn from_cdn_zip(zip: &[u8]) -> Result<Self> {
        let mut raw = Vec::new();
        super::chunk::unzip_single(zip, &mut raw)?;
        Self::parse(&raw)
    }

    /// Parse the sectioned binary format (payload, metadata, signature, end marker).
    pub fn parse(data: &[u8]) -> Result<Self> {
        let mut r = Reader { buf: data, pos: 0 };
        let mut payload = None;
        let mut metadata = None;
        let mut signature = None;

        loop {
            let magic = r.u32()?;
            match magic {
                END_MAGIC => break,
                PAYLOAD_MAGIC => {
                    let len = r.u32()? as usize;
                    payload = Some(ContentManifestPayload::decode(r.take(len)?)?);
                }
                METADATA_MAGIC => {
                    let len = r.u32()? as usize;
                    metadata = Some(ContentManifestMetadata::decode(r.take(len)?)?);
                }
                SIGNATURE_MAGIC => {
                    let len = r.u32()? as usize;
                    signature = Some(ContentManifestSignature::decode(r.take(len)?)?);
                }
                LEGACY_V4_MAGIC => {
                    return Err(Error::Corrupt(
                        "legacy v4 binary manifests are not supported".into(),
                    ));
                }
                other => {
                    return Err(Error::Corrupt(format!(
                        "unrecognized magic {other:08X} in depot manifest"
                    )));
                }
            }
        }

        let (Some(payload), Some(metadata), Some(_)) = (payload, metadata, signature) else {
            return Err(Error::Corrupt(
                "missing sections required for parsing depot manifest".into(),
            ));
        };

        let filenames_encrypted = metadata.filenames_encrypted();
        let mut files = Vec::with_capacity(payload.mappings.len());
        for m in payload.mappings {
            let mut chunks = Vec::with_capacity(m.chunks.len());
            for c in &m.chunks {
                chunks.push(ChunkData {
                    id: ChunkId::from_slice(c.sha())?,
                    checksum: c.crc(),
                    offset: c.offset(),
                    compressed_len: c.cb_compressed(),
                    uncompressed_len: c.cb_original(),
                });
            }
            let name = m.filename.unwrap_or_default();
            let link_target = m.linktarget.unwrap_or_default();
            files.push(FileData {
                name: if filenames_encrypted {
                    name
                } else {
                    normalize_name(&name)
                },
                name_hash: m.sha_filename.unwrap_or_default(),
                flags: m.flags.unwrap_or(0),
                size: m.size.unwrap_or(0),
                hash: m.sha_content.unwrap_or_default(),
                link_target: if filenames_encrypted {
                    link_target
                } else {
                    normalize_name(&link_target)
                },
                chunks,
            });
        }

        Ok(DepotManifest {
            depot_id: metadata.depot_id(),
            manifest_id: metadata.gid_manifest(),
            creation_time: metadata.creation_time(),
            filenames_encrypted,
            total_uncompressed: metadata.cb_disk_original(),
            total_compressed: metadata.cb_disk_compressed(),
            encrypted_crc: metadata.crc_encrypted(),
            files,
        })
    }

    /// Decrypt base64+AES encrypted filenames and link targets, then sort like Steam does.
    pub fn decrypt_filenames(&mut self, key: &DepotKey) -> Result<()> {
        if !self.filenames_encrypted {
            return Ok(());
        }
        let cipher = DepotCipher::new(key);
        if self.files.len() >= 1024 {
            self.files.par_iter_mut().try_for_each_init(
                DecryptScratch::default,
                |scratch, file| -> Result<()> {
                    file.name = decrypt_name(&file.name, &cipher, scratch)?;
                    if !file.link_target.is_empty() {
                        file.link_target = decrypt_name(&file.link_target, &cipher, scratch)?;
                    }
                    Ok(())
                },
            )?;
            self.files
                .par_sort_by(|a, b| cmp_ignore_ascii_case(&a.name, &b.name));
        } else {
            let mut scratch = DecryptScratch::default();
            for file in &mut self.files {
                file.name = decrypt_name(&file.name, &cipher, &mut scratch)?;
                if !file.link_target.is_empty() {
                    file.link_target = decrypt_name(&file.link_target, &cipher, &mut scratch)?;
                }
            }
            self.files
                .sort_by(|a, b| cmp_ignore_ascii_case(&a.name, &b.name));
        }
        self.filenames_encrypted = false;
        Ok(())
    }

    pub fn unique_chunk_count(&self) -> usize {
        let mut ids: Vec<ChunkId> = self
            .files
            .iter()
            .flat_map(|f| f.chunks.iter().map(|c| c.id))
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids.len()
    }

    /// Serialize in SteamKit2's format so caches are interchangeable with DepotDownloader.
    pub fn serialize(&self) -> Vec<u8> {
        let mut payload = ContentManifestPayload::default();
        for file in &self.files {
            let (filename, sha_filename) = if self.filenames_encrypted {
                (file.name.clone(), file.name_hash.clone())
            } else {
                let win = file.name.replace('/', "\\");
                let hash = Sha1::digest(win.to_lowercase().as_bytes());
                (win, Bytes::copy_from_slice(&hash))
            };
            payload.mappings.push(FileMapping {
                filename: Some(filename),
                size: Some(file.size),
                flags: Some(file.flags),
                sha_filename: Some(sha_filename),
                sha_content: Some(file.hash.clone()),
                chunks: file
                    .chunks
                    .iter()
                    .map(|c| ProtoChunk {
                        sha: Some(Bytes::copy_from_slice(&c.id.0)),
                        crc: Some(c.checksum),
                        offset: Some(c.offset),
                        cb_original: Some(c.uncompressed_len),
                        cb_compressed: Some(c.compressed_len),
                    })
                    .collect(),
                linktarget: if file.link_target.trim().is_empty() {
                    None
                } else if self.filenames_encrypted {
                    Some(file.link_target.clone())
                } else {
                    Some(file.link_target.replace('/', "\\"))
                },
            });
        }
        // Steam's depotcache orders files by upper-cased name; following it makes the output
        // byte-identical to the manifest Steam keeps for an installed depot.
        if !self.filenames_encrypted {
            let upper = |m: &FileMapping| {
                m.filename
                    .as_deref()
                    .unwrap_or_default()
                    .bytes()
                    .map(|b| b.to_ascii_uppercase())
                    .collect::<Vec<u8>>()
            };
            payload.mappings.sort_by_cached_key(upper);
        }
        let payload_bytes = payload.encode_to_vec();

        let mut crc = crc32fast::Hasher::new();
        crc.update(&(payload_bytes.len() as i32).to_le_bytes());
        crc.update(&payload_bytes);
        let crc = crc.finalize();

        let metadata = ContentManifestMetadata {
            depot_id: Some(self.depot_id),
            gid_manifest: Some(self.manifest_id),
            creation_time: Some(self.creation_time),
            filenames_encrypted: Some(self.filenames_encrypted),
            cb_disk_original: Some(self.total_uncompressed),
            cb_disk_compressed: Some(self.total_compressed),
            unique_chunks: Some(self.unique_chunk_count() as u32),
            crc_encrypted: Some(if self.filenames_encrypted {
                crc
            } else {
                self.encrypted_crc
            }),
            crc_clear: Some(if self.filenames_encrypted { 0 } else { crc }),
        };
        let metadata_bytes = metadata.encode_to_vec();

        let mut out = Vec::with_capacity(payload_bytes.len() + metadata_bytes.len() + 32);
        out.extend_from_slice(&PAYLOAD_MAGIC.to_le_bytes());
        out.extend_from_slice(&(payload_bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&payload_bytes);
        out.extend_from_slice(&METADATA_MAGIC.to_le_bytes());
        out.extend_from_slice(&(metadata_bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&metadata_bytes);
        out.extend_from_slice(&SIGNATURE_MAGIC.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&END_MAGIC.to_le_bytes());
        out
    }

    /// Save to `{dir}/{depot}_{manifest}.manifest` plus a `.sha` file holding its SHA-1.
    pub fn save_to_dir(&self, dir: &Path) -> Result<()> {
        let path = dir.join(format!("{}_{}.manifest", self.depot_id, self.manifest_id));
        let data = self.serialize();
        let tmp = path.with_extension("manifest.tmp");
        {
            let mut f = fs::File::create(&tmp)?;
            f.write_all(&data)?;
        }
        fs::rename(&tmp, &path)?;
        let sha = Sha1::digest(&data);
        let mut sha_path = path.into_os_string();
        sha_path.push(".sha");
        fs::write(sha_path, sha)?;
        Ok(())
    }

    /// Load a cached manifest if both it and its `.sha` exist and agree.
    /// Returns `Ok(None)` when absent; `Err` (with a message) when the checksum mismatches.
    pub fn load_from_dir(dir: &Path, depot_id: u32, manifest_id: u64) -> Result<Option<Self>> {
        let path = dir.join(format!("{depot_id}_{manifest_id}.manifest"));
        let data = match fs::read(&path) {
            Ok(d) => d,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut sha_path = path.into_os_string();
        sha_path.push(".sha");
        let expected = fs::read(sha_path).ok();
        let actual = Sha1::digest(&data);
        if expected.as_deref() != Some(actual.as_slice()) {
            return Err(Error::Corrupt(format!(
                "manifest {manifest_id} on disk did not match the expected checksum"
            )));
        }
        Ok(Some(Self::parse(&data)?))
    }
}

#[derive(Default)]
struct DecryptScratch {
    buf: Vec<u8>,
    compact: Vec<u8>,
}

fn decrypt_name(name: &str, cipher: &DepotCipher, scratch: &mut DecryptScratch) -> Result<String> {
    scratch.buf.clear();
    // Steam wraps long names across lines; .NET's FromBase64String skips the whitespace.
    let decoded = if name.bytes().any(|b| b.is_ascii_whitespace()) {
        scratch.compact.clear();
        scratch
            .compact
            .extend(name.bytes().filter(|b| !b.is_ascii_whitespace()));
        base64::engine::general_purpose::STANDARD.decode_vec(&scratch.compact, &mut scratch.buf)
    } else {
        base64::engine::general_purpose::STANDARD.decode_vec(name.as_bytes(), &mut scratch.buf)
    };
    decoded.map_err(|e| Error::Corrupt(format!("failed to base64 decode filename: {e}")))?;
    let plain = cipher
        .decrypt_in_place(&mut scratch.buf)
        .map_err(|_| Error::Corrupt("failed to decrypt filename (wrong depot key?)".into()))?;
    let len = plain.iter().rposition(|&b| b != 0).map_or(0, |p| p + 1);
    let s = String::from_utf8_lossy(&plain[..len]);
    Ok(normalize_name(&s))
}

/// Ordinal, ASCII case-insensitive comparison (what `StringComparer.OrdinalIgnoreCase` does for ASCII).
pub fn cmp_ignore_ascii_case(a: &str, b: &str) -> std::cmp::Ordering {
    let a = a.bytes().map(|c| c.to_ascii_uppercase());
    let b = b.bytes().map(|c| c.to_ascii_uppercase());
    a.cmp(b)
}

/// Format a unix timestamp (UTC) the way .NET prints a `DateTime` under the invariant
/// culture, which DepotDownloader uses: `MM/dd/yyyy HH:mm:ss`.
pub fn format_unix_time(ts: u32) -> String {
    let secs = ts as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!(
        "{:02}/{:02}/{:04} {:02}:{:02}:{:02}",
        m,
        d,
        y,
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> DepotManifest {
        DepotManifest {
            depot_id: 731,
            manifest_id: 123456789,
            creation_time: 1_700_000_000,
            filenames_encrypted: false,
            total_uncompressed: 10,
            total_compressed: 5,
            encrypted_crc: 42,
            files: vec![FileData {
                name: "bin/game.exe".into(),
                name_hash: Bytes::new(),
                flags: flags::EXECUTABLE,
                size: 10,
                hash: Bytes::from_static(&[1; 20]),
                link_target: String::new(),
                chunks: vec![ChunkData {
                    id: ChunkId([2; 20]),
                    checksum: 7,
                    offset: 0,
                    compressed_len: 5,
                    uncompressed_len: 10,
                }],
            }],
        }
    }

    #[test]
    fn serialize_roundtrip() {
        let m = sample();
        let parsed = DepotManifest::parse(&m.serialize()).unwrap();
        assert_eq!(parsed.depot_id, 731);
        assert_eq!(parsed.manifest_id, 123456789);
        assert_eq!(parsed.files.len(), 1);
        assert_eq!(parsed.files[0].name, "bin/game.exe");
        assert_eq!(parsed.files[0].chunks[0].id, ChunkId([2; 20]));
        assert_eq!(parsed.encrypted_crc, 42);
    }

    #[test]
    fn serialize_orders_files_like_steams_depotcache() {
        let mut m = sample();
        let template = m.files[0].clone();
        m.files = [
            "Data/Sound/a.pak",
            "Data/SoundBanks.pak",
            "Data/Sound",
            "Data/Shared_1.pak",
        ]
        .into_iter()
        .map(|name| FileData {
            name: name.into(),
            ..template.clone()
        })
        .collect();
        let names: Vec<String> = DepotManifest::parse(&m.serialize())
            .unwrap()
            .files
            .into_iter()
            .map(|f| f.name)
            .collect();
        // Upper-cased, 'B' sorts before '\', unlike lower-cased 'b'.
        assert_eq!(
            names,
            [
                "Data/Shared_1.pak",
                "Data/Sound",
                "Data/SoundBanks.pak",
                "Data/Sound/a.pak"
            ]
        );
    }

    #[test]
    fn time_format() {
        assert_eq!(format_unix_time(0), "01/01/1970 00:00:00");
        assert_eq!(format_unix_time(1_700_000_000), "11/14/2023 22:13:20");
    }

    #[test]
    fn decrypt_filenames_seq_and_parallel() {
        use aes::Aes256;
        use aes::cipher::{
            Array, BlockCipherEncrypt, BlockModeEncrypt, KeyInit, KeyIvInit, block_padding::Pkcs7,
        };

        fn seal_name(plain: &str, key: &DepotKey, iv: [u8; 16]) -> String {
            let mut bytes = plain.as_bytes().to_vec();
            bytes.push(0);
            let k = Array::from(*key);
            let iv_arr = Array::from(iv);
            let mut enc_iv = iv_arr;
            Aes256::new(&k).encrypt_block(&mut enc_iv);
            let mut buf = vec![0u8; bytes.len() + 16];
            buf[..bytes.len()].copy_from_slice(&bytes);
            let ct = cbc::Encryptor::<Aes256>::new(&k, &iv_arr)
                .encrypt_padded::<Pkcs7>(&mut buf, bytes.len())
                .unwrap();
            let mut raw = enc_iv.to_vec();
            raw.extend_from_slice(ct);
            base64::engine::general_purpose::STANDARD.encode(raw)
        }

        let key = [21u8; 32];
        for count in [3usize, 1100] {
            let mut files = Vec::with_capacity(count);
            for i in (0..count).rev() {
                let name = format!("dir\\file_{i:04}.bin");
                files.push(FileData {
                    name: seal_name(&name, &key, [(i & 0xFF) as u8; 16]),
                    name_hash: Bytes::new(),
                    flags: 0,
                    size: 0,
                    hash: Bytes::new(),
                    link_target: if i == 0 {
                        seal_name("dir\\target.bin", &key, [9u8; 16])
                    } else {
                        String::new()
                    },
                    chunks: Vec::new(),
                });
            }
            let mut m = DepotManifest {
                filenames_encrypted: true,
                files,
                ..Default::default()
            };
            m.decrypt_filenames(&key).unwrap();
            assert!(!m.filenames_encrypted);
            assert_eq!(m.files[0].name, "dir/file_0000.bin");
            assert_eq!(m.files[0].link_target, "dir/target.bin");
            assert_eq!(
                m.files[count - 1].name,
                format!("dir/file_{:04}.bin", count - 1)
            );
        }
    }
}
