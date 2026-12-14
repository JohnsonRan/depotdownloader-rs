//! Depot chunk processing: AES decrypt, decompress (VZstd / VZip-LZMA / PKZip) and
//! verify the Steam Adler-32 checksum. Port of SteamKit2 `DepotChunk.Process`.

use std::cell::RefCell;
use std::io::Read;

use liblzma::stream::{Action, Status, Stream};

use super::crypto::{DepotKey, symmetric_decrypt_in_place};
use crate::error::{Error, Result};

/// Steam's chunk checksum: Adler-32 seeded with 0 instead of the standard 1.
pub fn adler_hash(data: &[u8]) -> u32 {
    let mut h = simd_adler32::Adler32::from_checksum(0);
    h.write(data);
    h.finish()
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
    out.clear();
    let plain = symmetric_decrypt_in_place(data, key)?;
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

    if out.len() != expected {
        return Err(Error::Corrupt(format!(
            "chunk decompressed to {} bytes, expected {}",
            out.len(),
            expected
        )));
    }
    let crc = adler_hash(out);
    if crc != checksum {
        return Err(Error::Corrupt(format!(
            "chunk checksum mismatch ({crc:08x} != {checksum:08x}); corrupt download or wrong depot key"
        )));
    }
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
        return Err(Error::Corrupt(format!("VZstd size {size} != expected {expected}")));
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
        return Err(Error::Corrupt(format!("VZip size {size} != expected {expected}")));
    }
    let props = &buf[VZIP_HEADER_LEN..VZIP_HEADER_LEN + LZMA_PROPS_LEN];
    let compressed = &buf[VZIP_HEADER_LEN + LZMA_PROPS_LEN..n - VZIP_FOOTER_LEN];
    lzma_alone_decompress_into(props, compressed, size, out)
}

/// Decode raw LZMA1 data with known properties and size by presenting it to liblzma
/// as a `.lzma` ("alone") stream: 5 property bytes, 8 byte size, then the data.
fn lzma_alone_decompress_into(props: &[u8], compressed: &[u8], size: usize, out: &mut Vec<u8>) -> Result<()> {
    let mut header = [0u8; 13];
    header[..5].copy_from_slice(props);
    header[5..].copy_from_slice(&(size as u64).to_le_bytes());

    let lz = |e: liblzma::stream::Error| Error::Corrupt(format!("lzma: {e}"));
    let mut stream = Stream::new_lzma_decoder(u64::MAX).map_err(lz)?;
    out.clear();
    out.reserve(size);
    stream.process_vec(&header, out, Action::Run).map_err(lz)?;

    let mut input = compressed;
    loop {
        let before = stream.total_in();
        let status = stream.process_vec(input, out, Action::Finish).map_err(lz)?;
        let consumed = (stream.total_in() - before) as usize;
        input = &input[consumed..];
        if matches!(status, Status::StreamEnd) || out.len() >= size {
            break;
        }
        if consumed == 0 && input.is_empty() {
            break;
        }
        if out.len() == out.capacity() {
            out.reserve(size.saturating_sub(out.len()).max(1));
        }
    }
    Ok(())
}

fn pkzip_decompress_into(buf: &[u8], expected: usize, out: &mut Vec<u8>) -> Result<()> {
    out.clear();
    out.reserve(expected);
    unzip_single(buf, out)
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
        let data: Vec<u8> = (0..100_000u32).flat_map(|i| (i % 251).to_le_bytes()).collect();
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
        use liblzma::stream::{LzmaOptions, Stream};
        let data: Vec<u8> = (0..50_000u32).flat_map(|i| (i % 97).to_le_bytes()).collect();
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
        use aes::cipher::{BlockEncrypt, BlockEncryptMut, KeyInit, KeyIvInit, generic_array::GenericArray, block_padding::Pkcs7};

        fn seal_vzstd(plain: &[u8], key: &DepotKey, iv: [u8; 16]) -> Vec<u8> {
            let comp = zstd::bulk::compress(plain, 3).unwrap();
            let mut framed = b"VSZa\0\0\0\0".to_vec();
            framed.extend_from_slice(&comp);
            framed.extend_from_slice(&0u32.to_le_bytes());
            framed.extend_from_slice(&(plain.len() as u32).to_le_bytes());
            framed.extend_from_slice(&[0, 0, 0, 0]);
            framed.extend_from_slice(b"zsv");

            let ecb = Aes256::new(GenericArray::from_slice(key));
            let mut enc_iv = GenericArray::clone_from_slice(&iv);
            ecb.encrypt_block(&mut enc_iv);
            let cbc = cbc::Encryptor::<Aes256>::new(GenericArray::from_slice(key), GenericArray::from_slice(&iv));
            let mut body = vec![0u8; framed.len() + 16];
            body[..framed.len()].copy_from_slice(&framed);
            let ct = cbc.encrypt_padded_mut::<Pkcs7>(&mut body, framed.len()).unwrap();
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
        process_chunk_into(&mut c_big, &key, big.len() as u32, adler_hash(&big), &mut out).unwrap();
        assert_eq!(out, big);

        let reused_cap = out.capacity();
        process_chunk_into(&mut c_small, &key, small.len() as u32, adler_hash(&small), &mut out).unwrap();
        assert_eq!(out, small);
        assert_eq!(out.capacity(), reused_cap);
    }
}
