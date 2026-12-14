//! Depot chunk processing: AES decrypt, decompress (VZstd / VZip-LZMA / PKZip) and
//! verify the Steam Adler-32 checksum. Port of SteamKit2 `DepotChunk.Process`.

use std::cell::RefCell;
use std::io::Read;
use std::time::Instant;

use super::crypto::{DepotCipher, DepotKey};
use crate::error::{Error, Result};

/// Per-chunk CPU processing durations in nanoseconds.
#[derive(Default, Clone, Copy, Debug)]
pub struct ChunkTimings {
    pub decrypt_ns: u64,
    pub decompress_ns: u64,
    pub checksum_ns: u64,
}

/// Steam's chunk checksum: Adler-32 seeded with 0 instead of the standard 1.
pub fn adler_hash(data: &[u8]) -> u32 {
    let mut h = simd_adler32::Adler32::from_checksum(0);
    h.write(data);
    h.finish()
}

/// Process an encrypted chunk into `out` using a pre-expanded [`DepotCipher`].
/// `data` is decrypted in place as scratch space; `out` is cleared and reused.
pub fn process_chunk_with_cipher_into(
    data: &mut [u8],
    cipher: &DepotCipher,
    uncompressed_len: u32,
    checksum: u32,
    out: &mut Vec<u8>,
) -> Result<ChunkTimings> {
    out.clear();
    let t0 = Instant::now();
    let plain = cipher.decrypt_in_place(data)?;
    let t1 = Instant::now();
    if plain.len() < 16 {
        return Err(Error::Corrupt(format!(
            "not enough data in decrypted chunk ({} bytes)",
            plain.len()
        )));
    }

    let expected = uncompressed_len as usize;
    if plain.starts_with(b"VSZa") {
        vzstd_decompress_into(plain, expected, out)?;
    } else if plain.starts_with(b"VZa") {
        vzip_decompress_into(plain, expected, out)?;
    } else if plain.starts_with(b"PK\x03\x04") {
        pkzip_decompress_into(plain, expected, out)?;
    } else {
        return Err(Error::Corrupt(format!(
            "unexpected chunk compression (first bytes {})",
            hex::encode(&plain[..4])
        )));
    }
    let t2 = Instant::now();

    if out.len() != expected {
        return Err(Error::Corrupt(format!(
            "chunk decompressed to {} bytes, expected {}",
            out.len(),
            expected
        )));
    }
    let crc = adler_hash(out);
    let t3 = Instant::now();
    if crc != checksum {
        return Err(Error::Corrupt(format!(
            "chunk checksum mismatch ({crc:08x} != {checksum:08x}); corrupt download or wrong depot key"
        )));
    }
    Ok(ChunkTimings {
        decrypt_ns: (t1 - t0).as_nanos() as u64,
        decompress_ns: (t2 - t1).as_nanos() as u64,
        checksum_ns: (t3 - t2).as_nanos() as u64,
    })
}

/// Process an encrypted chunk into `out`. `data` is decrypted in place as scratch space.
/// `out` is cleared and reused, holding the verified decompressed bytes on success.
pub fn process_chunk_into(
    data: &mut [u8],
    key: &DepotKey,
    uncompressed_len: u32,
    checksum: u32,
    out: &mut Vec<u8>,
) -> Result<()> {
    let cipher = DepotCipher::new(key);
    process_chunk_with_cipher_into(data, &cipher, uncompressed_len, checksum, out)?;
    Ok(())
}

/// Process an encrypted chunk. `data` is consumed and reused as scratch space.
/// Returns the decompressed bytes after checking their length and checksum.
pub fn process_chunk(
    mut data: Vec<u8>,
    key: &DepotKey,
    uncompressed_len: u32,
    checksum: u32,
) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(uncompressed_len as usize);
    process_chunk_into(&mut data, key, uncompressed_len, checksum, &mut out)?;
    Ok(out)
}

const VZSTD_HEADER_LEN: usize = 8; // "VSZa" + crc32
const VZSTD_FOOTER_LEN: usize = 15; // crc32 + size + unknown + "zsv"

fn vzstd_decompress_into(buf: &[u8], expected: usize, out: &mut Vec<u8>) -> Result<()> {
    if buf.len() < VZSTD_HEADER_LEN + VZSTD_FOOTER_LEN {
        return Err(Error::Corrupt("VZstd data too short".into()));
    }
    let n = buf.len();
    if &buf[n - 3..] != b"zsv" {
        return Err(Error::Corrupt("missing VZstd footer".into()));
    }
    let size = u32::from_le_bytes(buf[n - 11..n - 7].try_into().unwrap()) as usize;
    if size != expected {
        return Err(Error::Corrupt(format!(
            "VZstd size {size} != expected {expected}"
        )));
    }
    let input = &buf[VZSTD_HEADER_LEN..n - VZSTD_FOOTER_LEN];

    thread_local! {
        static DCTX: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
    }
    DCTX.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.is_none() {
            *slot = Some(zstd::bulk::Decompressor::new()?);
        }
        let dctx = slot.as_mut().unwrap();
        out.clear();
        out.reserve(size);
        dctx.decompress_to_buffer(input, out)
            .map_err(|e| Error::Corrupt(format!("zstd: {e}")))?;
        Ok(())
    })
}

const VZIP_HEADER_LEN: usize = 7; // "VZ" + 'a' + crc/timestamp
const VZIP_FOOTER_LEN: usize = 10; // crc32 + size + "zv"
const LZMA_PROPS_LEN: usize = 5;

fn vzip_decompress_into(buf: &[u8], expected: usize, out: &mut Vec<u8>) -> Result<()> {
    if buf.len() < VZIP_HEADER_LEN + LZMA_PROPS_LEN + VZIP_FOOTER_LEN {
        return Err(Error::Corrupt("VZip data too short".into()));
    }
    let n = buf.len();
    let footer = &buf[n - VZIP_FOOTER_LEN..];
    if &footer[8..10] != b"zv" {
        return Err(Error::Corrupt("missing VZip footer".into()));
    }
    let size = u32::from_le_bytes(footer[4..8].try_into().unwrap()) as usize;
    if size != expected {
        return Err(Error::Corrupt(format!(
            "VZip size {size} != expected {expected}"
        )));
    }
    let props = &buf[VZIP_HEADER_LEN..VZIP_HEADER_LEN + LZMA_PROPS_LEN];
    let compressed = &buf[VZIP_HEADER_LEN + LZMA_PROPS_LEN..n - VZIP_FOOTER_LEN];
    lzma_alone_decompress_into(props, compressed, size, out)
}

const MAX_RETAINED_LZMA_DICT: u32 = 16 * 1024 * 1024;

struct ReusableLzmaDecoder {
    raw: liblzma_sys::lzma_stream,
}

impl ReusableLzmaDecoder {
    fn new() -> Self {
        Self {
            raw: unsafe { std::mem::zeroed() },
        }
    }

    fn reset_hard(&mut self) {
        unsafe {
            liblzma_sys::lzma_end(&mut self.raw);
            self.raw = std::mem::zeroed();
        }
    }

    fn decompress(
        &mut self,
        props: &[u8],
        compressed: &[u8],
        size: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let mut header = [0u8; 13];
        header[..5].copy_from_slice(props);
        header[5..].copy_from_slice(&(size as u64).to_le_bytes());

        // `lzma_alone_decoder` reuses internal allocations and dictionary memory across calls
        // when the dictionary size matches.
        let rc = unsafe { liblzma_sys::lzma_alone_decoder(&mut self.raw, u64::MAX) };
        if rc != liblzma_sys::LZMA_OK {
            self.reset_hard();
            return Err(Error::Corrupt(format!("lzma init failed ({rc})")));
        }

        out.clear();
        out.reserve(size.max(1));

        let mut hdr = &header[..];
        while !hdr.is_empty() {
            if out.len() == out.capacity() {
                out.reserve(4096);
            }
            let spare = out.spare_capacity_mut();
            let out_cap = spare.len();
            self.raw.next_in = hdr.as_ptr();
            self.raw.avail_in = hdr.len();
            self.raw.next_out = spare.as_mut_ptr().cast::<u8>();
            self.raw.avail_out = out_cap;
            let rc = unsafe { liblzma_sys::lzma_code(&mut self.raw, liblzma_sys::LZMA_RUN) };
            let consumed = hdr.len() - self.raw.avail_in;
            let produced = out_cap - self.raw.avail_out;
            hdr = &hdr[consumed..];
            unsafe {
                out.set_len(out.len() + produced);
            }
            if !matches!(rc, liblzma_sys::LZMA_OK | liblzma_sys::LZMA_BUF_ERROR) || consumed == 0 {
                self.reset_hard();
                return Err(Error::Corrupt(format!("lzma header failed ({rc})")));
            }
        }

        let mut input = compressed;
        loop {
            if out.len() == out.capacity() {
                out.reserve(size.saturating_sub(out.len()).max(4096));
            }
            let spare = out.spare_capacity_mut();
            let out_cap = spare.len();
            self.raw.next_in = input.as_ptr();
            self.raw.avail_in = input.len();
            self.raw.next_out = spare.as_mut_ptr().cast::<u8>();
            self.raw.avail_out = out_cap;

            let rc = unsafe { liblzma_sys::lzma_code(&mut self.raw, liblzma_sys::LZMA_FINISH) };
            let consumed = input.len() - self.raw.avail_in;
            let produced = out_cap - self.raw.avail_out;
            input = &input[consumed..];
            unsafe {
                out.set_len(out.len() + produced);
            }

            match rc {
                liblzma_sys::LZMA_STREAM_END => break,
                liblzma_sys::LZMA_OK | liblzma_sys::LZMA_BUF_ERROR => {
                    if out.len() >= size {
                        break;
                    }
                    if self.raw.avail_out == 0 {
                        out.reserve(size.saturating_sub(out.len()).max(4096));
                        continue;
                    }
                    if consumed == 0 && produced == 0 {
                        if input.is_empty() {
                            break;
                        }
                        self.reset_hard();
                        return Err(Error::Corrupt("lzma: stalled stream".into()));
                    }
                }
                err_code => {
                    self.reset_hard();
                    return Err(Error::Corrupt(format!("lzma error ({err_code})")));
                }
            }
        }

        let dict_size = u32::from_le_bytes(props[1..5].try_into().unwrap());
        if dict_size > MAX_RETAINED_LZMA_DICT {
            self.reset_hard();
        }
        Ok(())
    }
}

impl Drop for ReusableLzmaDecoder {
    fn drop(&mut self) {
        unsafe {
            liblzma_sys::lzma_end(&mut self.raw);
        }
    }
}

/// Decode raw LZMA1 data with known properties and size by presenting it to liblzma
/// as a `.lzma` ("alone") stream: 5 property bytes, 8 byte size, then the data.
fn lzma_alone_decompress_into(
    props: &[u8],
    compressed: &[u8],
    size: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    thread_local! {
        static LZMA: RefCell<ReusableLzmaDecoder> = RefCell::new(ReusableLzmaDecoder::new());
    }
    LZMA.with(|cell| cell.borrow_mut().decompress(props, compressed, size, out))
}

fn pkzip_decompress_into(buf: &[u8], expected: usize, out: &mut Vec<u8>) -> Result<()> {
    if buf.len() >= 30 && &buf[..4] == b"PK\x03\x04" {
        let flags = u16::from_le_bytes(buf[6..8].try_into().unwrap());
        let method = u16::from_le_bytes(buf[8..10].try_into().unwrap());
        let comp_size = u32::from_le_bytes(buf[18..22].try_into().unwrap()) as usize;
        let uncomp_size = u32::from_le_bytes(buf[22..26].try_into().unwrap()) as usize;
        let name_len = u16::from_le_bytes(buf[26..28].try_into().unwrap()) as usize;
        let extra_len = u16::from_le_bytes(buf[28..30].try_into().unwrap()) as usize;
        let data_start = 30usize.saturating_add(name_len).saturating_add(extra_len);

        if (flags & 0x0009) == 0
            && comp_size != u32::MAX as usize
            && uncomp_size == expected
            && let Some(data_end) = data_start.checked_add(comp_size)
            && data_end <= buf.len()
        {
            let payload = &buf[data_start..data_end];
            match method {
                0 if comp_size == expected => {
                    out.clear();
                    out.extend_from_slice(payload);
                    return Ok(());
                }
                8 => {
                    return deflate_raw_into(payload, expected, out);
                }
                _ => {}
            }
        }
    }

    out.clear();
    out.reserve(expected);
    unzip_single(buf, out)
}

fn deflate_raw_into(mut input: &[u8], expected: usize, out: &mut Vec<u8>) -> Result<()> {
    thread_local! {
        static INFLATE: RefCell<flate2::Decompress> = RefCell::new(flate2::Decompress::new(false));
    }
    INFLATE.with(|cell| {
        let mut inf = cell.borrow_mut();
        inf.reset(false);
        out.clear();
        out.reserve(expected.max(1));
        loop {
            if out.len() == out.capacity() {
                out.reserve(expected.saturating_sub(out.len()).max(4096));
            }
            let before_in = inf.total_in();
            let status = inf
                .decompress_vec(input, out, flate2::FlushDecompress::Finish)
                .map_err(|e| Error::Corrupt(format!("deflate: {e}")))?;
            let consumed = (inf.total_in() - before_in) as usize;
            input = &input[consumed..];
            match status {
                flate2::Status::StreamEnd => break,
                flate2::Status::Ok | flate2::Status::BufError => {
                    if out.len() == out.capacity() {
                        out.reserve(expected.saturating_sub(out.len()).max(4096));
                    } else if consumed == 0 && input.is_empty() {
                        return Err(Error::Corrupt("deflate: unexpected end of stream".into()));
                    } else if consumed == 0 {
                        return Err(Error::Corrupt("deflate: stalled stream".into()));
                    }
                }
            }
        }
        Ok(())
    })
}

/// Extract the only entry of a zip archive (CDN manifests and legacy PKZip chunks).
pub fn unzip_single(buf: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let mut archive = zip::ZipArchive::new(std::io::Cursor::new(buf))
        .map_err(|e| Error::Corrupt(format!("zip: {e}")))?;
    if archive.is_empty() {
        return Err(Error::Corrupt("zip archive is empty".into()));
    }
    let mut entry = archive
        .by_index(0)
        .map_err(|e| Error::Corrupt(format!("zip: {e}")))?;
    out.reserve(entry.size() as usize);
    entry.read_to_end(out)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adler_seed_zero() {
        // Steam uses seed 0: a=0,b=0. For "a" -> a=97, b=97.
        assert_eq!(adler_hash(b"a"), (97u32 << 16) | 97);
        assert_eq!(adler_hash(b""), 0);
    }

    #[test]
    fn vzstd_roundtrip() {
        let data: Vec<u8> = (0..100_000u32)
            .flat_map(|i| (i % 251).to_le_bytes())
            .collect();
        let comp = zstd::bulk::compress(&data, 3).unwrap();
        let mut buf = b"VSZa\0\0\0\0".to_vec();
        buf.extend_from_slice(&comp);
        buf.extend_from_slice(&0u32.to_le_bytes()); // crc
        buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
        buf.extend_from_slice(&[0, 0, 0, 0]); // unknown
        buf.extend_from_slice(b"zsv");
        let mut out = Vec::new();
        vzstd_decompress_into(&buf, data.len(), &mut out).unwrap();
        assert_eq!(out, data);
    }

    #[test]
    fn vzip_roundtrip() {
        use liblzma::stream::{Action, LzmaOptions, Status, Stream};
        let data: Vec<u8> = (0..50_000u32)
            .flat_map(|i| (i % 97).to_le_bytes())
            .collect();
        // Produce a .lzma (alone) stream and convert it to VZip layout.
        let opts = LzmaOptions::new_preset(6).unwrap();
        let mut enc = Stream::new_lzma_encoder(&opts).unwrap();
        let mut alone = Vec::with_capacity(data.len());
        enc.process_vec(&data, &mut alone, Action::Finish).unwrap();
        loop {
            alone.reserve(4096);
            if let Status::StreamEnd = enc.process_vec(&[], &mut alone, Action::Finish).unwrap() {
                break;
            }
        }
        let props = &alone[..5];
        let body = &alone[13..]; // skip size field (unknown size + end marker)
        let mut buf = b"VZa\0\0\0\0".to_vec();
        buf.extend_from_slice(props);
        buf.extend_from_slice(body);
        buf.extend_from_slice(&0u32.to_le_bytes());
        buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
        buf.extend_from_slice(b"zv");
        let mut out = Vec::new();
        vzip_decompress_into(&buf, data.len(), &mut out).unwrap();
        assert_eq!(out, data);
    }

    #[test]
    fn process_chunk_into_reuses_buffer_across_sizes() {
        use aes::Aes256;
        use aes::cipher::{
            Array, BlockCipherEncrypt, BlockModeEncrypt, KeyInit, KeyIvInit, block_padding::Pkcs7,
        };

        fn seal_vzstd(plain: &[u8], key: &DepotKey, iv: [u8; 16]) -> Vec<u8> {
            let comp = zstd::bulk::compress(plain, 3).unwrap();
            let mut framed = b"VSZa\0\0\0\0".to_vec();
            framed.extend_from_slice(&comp);
            framed.extend_from_slice(&0u32.to_le_bytes());
            framed.extend_from_slice(&(plain.len() as u32).to_le_bytes());
            framed.extend_from_slice(&[0, 0, 0, 0]);
            framed.extend_from_slice(b"zsv");

            let key = Array::from(*key);
            let iv = Array::from(iv);
            let ecb = Aes256::new(&key);
            let mut enc_iv = iv;
            ecb.encrypt_block(&mut enc_iv);
            let cbc = cbc::Encryptor::<Aes256>::new(&key, &iv);
            let mut body = vec![0u8; framed.len() + 16];
            body[..framed.len()].copy_from_slice(&framed);
            let ct = cbc
                .encrypt_padded::<Pkcs7>(&mut body, framed.len())
                .unwrap();
            let mut out = enc_iv.to_vec();
            out.extend_from_slice(ct);
            out
        }

        let key = [42u8; 32];
        let big: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        let small: Vec<u8> = (0..128u32).map(|i| ((i * 7 + 3) % 251) as u8).collect();
        let mut c_big = seal_vzstd(&big, &key, [1u8; 16]);
        let mut c_small = seal_vzstd(&small, &key, [2u8; 16]);

        let mut out = vec![0xAAu8; 8192];
        process_chunk_into(
            &mut c_big,
            &key,
            big.len() as u32,
            adler_hash(&big),
            &mut out,
        )
        .unwrap();
        assert_eq!(out, big);

        let reused_cap = out.capacity();
        process_chunk_into(
            &mut c_small,
            &key,
            small.len() as u32,
            adler_hash(&small),
            &mut out,
        )
        .unwrap();
        assert_eq!(out, small);
        assert_eq!(out.capacity(), reused_cap);
    }

    #[test]
    fn vzip_reuses_decoder_across_multiple_chunks() {
        use liblzma::stream::{Action, LzmaOptions, Status, Stream};

        fn build_vzip(data: &[u8]) -> Vec<u8> {
            let opts = LzmaOptions::new_preset(6).unwrap();
            let mut enc = Stream::new_lzma_encoder(&opts).unwrap();
            let mut alone = Vec::with_capacity(data.len() + 64);
            enc.process_vec(data, &mut alone, Action::Finish).unwrap();
            loop {
                alone.reserve(4096);
                if let Status::StreamEnd = enc.process_vec(&[], &mut alone, Action::Finish).unwrap()
                {
                    break;
                }
            }
            let props = &alone[..5];
            let body = &alone[13..];
            let mut buf = b"VZa\0\0\0\0".to_vec();
            buf.extend_from_slice(props);
            buf.extend_from_slice(body);
            buf.extend_from_slice(&0u32.to_le_bytes());
            buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
            buf.extend_from_slice(b"zv");
            buf
        }

        let a: Vec<u8> = (0..12_000u32)
            .flat_map(|i| (i % 131).to_le_bytes())
            .collect();
        let b: Vec<u8> = (0..8_000u32)
            .flat_map(|i| ((i * 3) % 199).to_le_bytes())
            .collect();
        let va = build_vzip(&a);
        let mut bad = build_vzip(&b);
        let mid = bad.len() / 2;
        bad[mid] ^= 0xFF;
        let vb = build_vzip(&b);

        let mut out = Vec::new();
        vzip_decompress_into(&va, a.len(), &mut out).unwrap();
        assert_eq!(out, a);

        // A corrupt stream must leave the thread-local decoder clean for subsequent chunks.
        let _ = vzip_decompress_into(&bad, b.len(), &mut out);
        vzip_decompress_into(&vb, b.len(), &mut out).unwrap();
        assert_eq!(out, b);
    }

    #[test]
    fn pkzip_roundtrip_stored_deflate_and_fallback() {
        use std::io::Write;
        use zip::write::SimpleFileOptions;
        use zip::{CompressionMethod, ZipWriter};

        fn build_zip(data: &[u8], method: CompressionMethod) -> Vec<u8> {
            let mut cursor = std::io::Cursor::new(Vec::new());
            {
                let mut zw = ZipWriter::new(&mut cursor);
                let opts = SimpleFileOptions::default().compression_method(method);
                zw.start_file("chunk", opts).unwrap();
                zw.write_all(data).unwrap();
                zw.finish().unwrap();
            }
            cursor.into_inner()
        }

        let data: Vec<u8> = (0..32_000u32)
            .flat_map(|i| (i % 61).to_le_bytes())
            .collect();
        let stored = build_zip(&data, CompressionMethod::Stored);
        let deflated = build_zip(&data, CompressionMethod::Deflated);

        let mut out = Vec::new();
        pkzip_decompress_into(&stored, data.len(), &mut out).unwrap();
        assert_eq!(out, data);

        pkzip_decompress_into(&deflated, data.len(), &mut out).unwrap();
        assert_eq!(out, data);

        // Set data-descriptor flag (bit 3) and zero header sizes to force unzip_single fallback.
        let mut with_dd = deflated.clone();
        with_dd[6] |= 0x08;
        with_dd[18..26].fill(0);
        // Also test ZipWriter-produced stream fallback cleanly on valid archive with mismatched header flag check:
        // unzip_single still succeeds if Central Directory has sizes, whereas setting LFH flag without DD falls back to zip crate.
        // Here `zip` wrote no DD bytes so Central Directory still resolves entry cleanly.
        pkzip_decompress_into(&with_dd, data.len(), &mut out).unwrap();
        assert_eq!(out, data);
    }
}
