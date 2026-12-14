//! Steam symmetric crypto: AES-256 where the IV is itself ECB-encrypted and prepended
//! to the CBC/PKCS#7 ciphertext. Used for depot chunks and manifest filenames.

use aes::Aes256;
use aes::cipher::generic_array::GenericArray;
use aes::cipher::{BlockDecrypt, BlockDecryptMut, KeyInit, KeyIvInit, block_padding::Pkcs7};

use crate::error::{Error, Result};

pub type DepotKey = [u8; 32];

/// Decrypt `data` in place (IV block followed by CBC ciphertext) and return the
/// plaintext range within `data` (it starts at offset 16).
pub fn symmetric_decrypt_in_place<'a>(data: &'a mut [u8], key: &DepotKey) -> Result<&'a mut [u8]> {
    if data.len() < 32 || (data.len() - 16) % 16 != 0 {
        return Err(Error::Corrupt(format!(
            "encrypted buffer has invalid length {}",
            data.len()
        )));
    }

    let ecb = Aes256::new(GenericArray::from_slice(key));
    let mut iv = GenericArray::clone_from_slice(&data[..16]);
    ecb.decrypt_block(&mut iv);

    let (_, body) = data.split_at_mut(16);
    let cbc = cbc::Decryptor::<Aes256>::new(GenericArray::from_slice(key), &iv);
    let len = cbc
        .decrypt_padded_mut::<Pkcs7>(body)
        .map_err(|_| Error::Corrupt("bad PKCS#7 padding (wrong depot key?)".into()))?
        .len();
    Ok(&mut body[..len])
}

/// Decrypt into a freshly allocated buffer.
pub fn symmetric_decrypt(data: &[u8], key: &DepotKey) -> Result<Vec<u8>> {
    let mut buf = data.to_vec();
    let len = symmetric_decrypt_in_place(&mut buf, key)?.len();
    buf.drain(..16);
    buf.truncate(len);
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aes::cipher::{BlockEncrypt, BlockEncryptMut, block_padding::Pkcs7};

    fn encrypt(plain: &[u8], key: &DepotKey, iv: [u8; 16]) -> Vec<u8> {
        let ecb = Aes256::new(GenericArray::from_slice(key));
        let mut enc_iv = GenericArray::clone_from_slice(&iv);
        ecb.encrypt_block(&mut enc_iv);
        let cbc = cbc::Encryptor::<Aes256>::new(GenericArray::from_slice(key), GenericArray::from_slice(&iv));
        let mut buf = vec![0u8; plain.len() + 16];
        buf[..plain.len()].copy_from_slice(plain);
        let ct = cbc.encrypt_padded_mut::<Pkcs7>(&mut buf, plain.len()).unwrap();
        let mut out = enc_iv.to_vec();
        out.extend_from_slice(ct);
        out
    }

    #[test]
    fn roundtrip() {
        let key = [7u8; 32];
        for len in [0usize, 1, 15, 16, 17, 1000] {
            let plain: Vec<u8> = (0..len).map(|i| i as u8).collect();
            let ct = encrypt(&plain, &key, [3u8; 16]);
            assert_eq!(symmetric_decrypt(&ct, &key).unwrap(), plain);
        }
    }

    #[test]
    fn wrong_key_fails_or_differs() {
        let ct = encrypt(b"hello world", &[1u8; 32], [9u8; 16]);
        match symmetric_decrypt(&ct, &[2u8; 32]) {
            Ok(p) => assert_ne!(p, b"hello world"),
            Err(_) => {}
        }
    }
}
