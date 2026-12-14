//! Steam symmetric crypto: AES-256 where the IV is itself ECB-encrypted and prepended
//! to the CBC/PKCS#7 ciphertext. Used for depot chunks and manifest filenames.

use aes::Aes256Dec;
use aes::cipher::{
    Array, BlockCipherDecrypt, BlockModeDecrypt, InnerIvInit, KeyInit, block_padding::Pkcs7,
};

use crate::error::{Error, Result};

pub type DepotKey = [u8; 32];

/// Pre-expanded AES-256 decryption key schedule for a depot.
#[derive(Clone)]
pub struct DepotCipher {
    cipher: Aes256Dec,
}

impl DepotCipher {
    /// Expand the AES-256 decryption key schedule once for reuse across chunks and filenames.
    pub fn new(key: &DepotKey) -> Self {
        let key = Array::from(*key);
        Self {
            cipher: Aes256Dec::new(&key),
        }
    }

    /// Decrypt `data` in place (IV block followed by CBC ciphertext) and return the
    /// plaintext range within `data` (starting at offset 16).
    pub fn decrypt_in_place<'a>(&self, data: &'a mut [u8]) -> Result<&'a mut [u8]> {
        if data.len() < 32 || !(data.len() - 16).is_multiple_of(16) {
            return Err(Error::Corrupt(format!(
                "encrypted buffer has invalid length {}",
                data.len()
            )));
        }

        let mut iv = Array::from(<[u8; 16]>::try_from(&data[..16]).unwrap());
        self.cipher.decrypt_block(&mut iv);

        let (_, body) = data.split_at_mut(16);
        let cbc = cbc::Decryptor::<Aes256Dec>::inner_iv_init(self.cipher.clone(), &iv);
        let len = cbc
            .decrypt_padded::<Pkcs7>(body)
            .map_err(|_| Error::Corrupt("bad PKCS#7 padding (wrong depot key?)".into()))?
            .len();
        Ok(&mut body[..len])
    }
}

/// Decrypt `data` in place (IV block followed by CBC ciphertext) and return the
/// plaintext range within `data` (it starts at offset 16).
pub fn symmetric_decrypt_in_place<'a>(data: &'a mut [u8], key: &DepotKey) -> Result<&'a mut [u8]> {
    DepotCipher::new(key).decrypt_in_place(data)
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
    use aes::Aes256;
    use aes::cipher::{BlockCipherEncrypt, BlockModeEncrypt, KeyIvInit, block_padding::Pkcs7};

    fn encrypt(plain: &[u8], key: &DepotKey, iv: [u8; 16]) -> Vec<u8> {
        let key = Array::from(*key);
        let iv = Array::from(iv);
        let ecb = Aes256::new(&key);
        let mut enc_iv = iv;
        ecb.encrypt_block(&mut enc_iv);
        let cbc = cbc::Encryptor::<Aes256>::new(&key, &iv);
        let mut buf = vec![0u8; plain.len() + 16];
        buf[..plain.len()].copy_from_slice(plain);
        let ct = cbc.encrypt_padded::<Pkcs7>(&mut buf, plain.len()).unwrap();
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
        if let Ok(p) = symmetric_decrypt(&ct, &[2u8; 32]) {
            assert_ne!(p, b"hello world")
        }
    }

    #[test]
    fn depot_cipher_reuses_schedule_across_messages() {
        let key = [13u8; 32];
        let cipher = DepotCipher::new(&key);
        for (i, iv_byte) in [1u8, 7, 42, 99].into_iter().enumerate() {
            let plain: Vec<u8> = (0..(i * 31 + 5)).map(|b| b as u8).collect();
            let mut ct = encrypt(&plain, &key, [iv_byte; 16]);
            let dec = cipher.decrypt_in_place(&mut ct).unwrap();
            assert_eq!(dec, plain.as_slice());
        }
        let mut short = vec![0u8; 16];
        assert!(cipher.decrypt_in_place(&mut short).is_err());
    }
}
