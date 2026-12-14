//! Persistent state, binary compatible with DepotDownloader: protobuf messages written
//! through a raw DEFLATE stream (what .NET's `DeflateStream` produces).

use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use flate2::Compression;
use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;
use prost::Message;

use crate::error::Result;

fn load_proto<M: Message + Default>(path: &Path) -> Result<Option<M>> {
    let data = match fs::read(path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut raw = Vec::new();
    DeflateDecoder::new(&data[..]).read_to_end(&mut raw)?;
    Ok(Some(M::decode(&raw[..])?))
}

fn save_proto<M: Message>(path: &Path, msg: &M) -> Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let mut enc = DeflateEncoder::new(Vec::new(), Compression::default());
    enc.write_all(&msg.encode_to_vec())?;
    let data = enc.finish()?;
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, data)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

#[derive(Clone, PartialEq, Message)]
struct DepotConfigProto {
    #[prost(map = "uint32, uint64", tag = "1")]
    installed_manifest_ids: HashMap<u32, u64>,
}

/// `.DepotDownloader/depot.config`: the manifest currently installed for each depot.
pub struct DepotConfigStore {
    path: PathBuf,
    data: DepotConfigProto,
}

impl DepotConfigStore {
    pub fn load(path: PathBuf) -> Result<Self> {
        let data = load_proto(&path)?.unwrap_or_default();
        Ok(DepotConfigStore { path, data })
    }

    pub fn installed_manifest(&self, depot_id: u32) -> Option<u64> {
        self.data.installed_manifest_ids.get(&depot_id).copied()
    }

    pub fn set_installed_manifest(&mut self, depot_id: u32, manifest_id: u64) {
        self.data
            .installed_manifest_ids
            .insert(depot_id, manifest_id);
    }

    pub fn save(&self) -> Result<()> {
        save_proto(&self.path, &self.data)
    }
}

#[derive(Clone, PartialEq, Message)]
struct AccountSettingsProto {
    #[prost(map = "string, int32", tag = "2")]
    content_server_penalty: HashMap<String, i32>,
    #[prost(map = "string, string", tag = "4")]
    login_tokens: HashMap<String, String>,
    #[prost(map = "string, string", tag = "5")]
    guard_data: HashMap<String, String>,
}

/// Saved refresh tokens and Steam Guard data, keyed by account name (case-insensitive).
pub struct AccountSettingsStore {
    path: PathBuf,
    data: AccountSettingsProto,
}

fn find_key<'a, V>(map: &'a HashMap<String, V>, key: &str) -> Option<&'a String> {
    map.keys().find(|k| k.eq_ignore_ascii_case(key))
}

impl AccountSettingsStore {
    pub fn default_path() -> PathBuf {
        if let Ok(p) = std::env::var("DEPOTDOWNLOADER_CONFIG_DIR") {
            return PathBuf::from(p).join("account.config");
        }
        directories::ProjectDirs::from("", "", "DepotDownloader-rs")
            .map(|d| d.config_dir().join("account.config"))
            .unwrap_or_else(|| PathBuf::from("account.config"))
    }

    pub fn load(path: PathBuf) -> Self {
        let data = match load_proto(&path) {
            Ok(d) => d.unwrap_or_default(),
            Err(e) => {
                eprintln!("Failed to load account settings: {e}");
                AccountSettingsProto::default()
            }
        };
        AccountSettingsStore { path, data }
    }

    pub fn save(&self) {
        if let Err(e) = save_proto(&self.path, &self.data) {
            eprintln!("Failed to save account settings: {e}");
        }
    }

    pub fn login_token(&self, user: &str) -> Option<&str> {
        find_key(&self.data.login_tokens, user).map(|k| self.data.login_tokens[k].as_str())
    }

    pub fn set_login_token(&mut self, user: &str, token: String) {
        if let Some(k) = find_key(&self.data.login_tokens, user).cloned() {
            self.data.login_tokens.remove(&k);
        }
        self.data.login_tokens.insert(user.to_string(), token);
    }

    pub fn remove_login_token(&mut self, user: &str) {
        if let Some(k) = find_key(&self.data.login_tokens, user).cloned() {
            self.data.login_tokens.remove(&k);
        }
    }

    pub fn guard_data(&self, user: &str) -> Option<&str> {
        find_key(&self.data.guard_data, user).map(|k| self.data.guard_data[k].as_str())
    }

    pub fn set_guard_data(&mut self, user: &str, data: Option<String>) {
        if let Some(k) = find_key(&self.data.guard_data, user).cloned() {
            self.data.guard_data.remove(&k);
        }
        if let Some(d) = data {
            self.data.guard_data.insert(user.to_string(), d);
        }
    }

    pub fn server_penalty(&self, host: &str) -> i32 {
        self.data
            .content_server_penalty
            .get(host)
            .copied()
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn depot_config_roundtrip() {
        let dir = std::env::temp_dir().join(format!("ddrs-test-{}", std::process::id()));
        let path = dir.join("depot.config");
        let mut s = DepotConfigStore::load(path.clone()).unwrap();
        s.set_installed_manifest(731, 42);
        s.set_installed_manifest(732, u64::MAX);
        s.save().unwrap();
        let s2 = DepotConfigStore::load(path).unwrap();
        assert_eq!(s2.installed_manifest(731), Some(42));
        assert_eq!(s2.installed_manifest(732), Some(u64::MAX));
        let _ = fs::remove_dir_all(dir);
    }
}
