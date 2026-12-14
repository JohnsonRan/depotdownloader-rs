//! Port of DepotDownloader's `ContentDownloader`: resolves apps, branches and depots,
//! fetches manifests and drives the download engine.

pub mod engine;
pub mod plan;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::future::Future;
use std::io::Write;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rayon::prelude::*;
use regex::Regex;

use crate::cdn::{self, CdnPool, DepotRef, PoolConfig};
use crate::depot::crypto::DepotKey;
use crate::depot::manifest::{DepotManifest, FileData, format_unix_time};
use crate::error::{Error, Result};
use crate::steam::client::SteamClient;
use crate::steam::kv::KeyValue;
use crate::store::{AccountSettingsStore, DepotConfigStore};
use engine::{DepotTask, EngineConfig, FileTask};
use plan::{display_path, join_manifest_path, plan_file};

pub const INVALID_APP_ID: u32 = u32::MAX;
pub const INVALID_DEPOT_ID: u32 = u32::MAX;
pub const INVALID_MANIFEST_ID: u64 = u64::MAX;
pub const DEFAULT_BRANCH: &str = "public";

const DEFAULT_DOWNLOAD_DIR: &str = "depots";
const CONFIG_DIR: &str = ".DepotDownloader";
const ANON_PACKAGE: u32 = 17906;
const MAX_DEPOT_KEY_ATTEMPTS: usize = 5;
const MAX_MANIFEST_ATTEMPTS: usize = 5;

async fn sleep_or_cancel(dur: Duration, cancel: &AtomicBool) -> Result<()> {
    let deadline = Instant::now() + dur;
    loop {
        if cancel.load(Ordering::SeqCst) {
            return Err(Error::Cancelled);
        }
        let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
            return Ok(());
        };
        tokio::time::sleep(rem.min(Duration::from_millis(100))).await;
    }
}

fn tool_parent_app_id(common: Option<&KeyValue>, is_app_check: bool) -> Option<u32> {
    if !is_app_check {
        return None;
    }
    let common = common?;
    if !common.get("type").as_str().is_some_and(|t| t.eq_ignore_ascii_case("Tool")) {
        return None;
    }
    common.get("parent").as_u32().filter(|&p| p != 0)
}

fn packages_grant_access<'a>(
    packages: impl IntoIterator<Item = &'a KeyValue>,
    common: Option<&KeyValue>,
    depot_id: u32,
    is_app_check: bool,
) -> bool {
    let parent_app_id = tool_parent_app_id(common, is_app_check);
    for pkg in packages {
        let app_ids = &pkg.get("appids").children;
        if app_ids.iter().any(|c| c.as_u32() == Some(depot_id)) {
            return true;
        }
        if pkg.get("depotids").children.iter().any(|c| c.as_u32() == Some(depot_id)) {
            return true;
        }
        if let Some(parent) = parent_app_id
            && app_ids.iter().any(|c| c.as_u32() == Some(parent))
        {
            return true;
        }
    }
    common.is_some_and(|c| c.get("FreeToDownload").as_bool())
}

fn depot_effective_branch<'a>(depots: Option<&KeyValue>, depot_id: u32, requested: &'a str) -> &'a str {
    let shared = depots
        .map(|d| d.get(&depot_id.to_string()).get("sharedinstall").as_bool())
        .unwrap_or(false);
    if shared { DEFAULT_BRANCH } else { requested }
}

/// Workshop file types that can be downloaded (EWorkshopFileType).
const SUPPORTED_WORKSHOP_TYPES: &[u32] = &[0, 3, 5, 10, 11, 12];
const WORKSHOP_COLLECTION: u32 = 2;

/// The `-filelist` filter: exact paths (case-insensitive) and `regex:` patterns.
#[derive(Default)]
pub struct FileFilter {
    exact: HashSet<String>,
    regexes: Vec<Regex>,
}

impl FileFilter {
    /// Like File.ReadAllLines, recognize BOMs in lists written by Windows editors and PowerShell.
    pub fn load(path: &Path) -> Result<Self> {
        let bytes = fs::read(path)?;
        let decode = match bytes.as_slice() {
            [0xff, 0xfe, ..] => u16::from_le_bytes,
            [0xfe, 0xff, ..] => u16::from_be_bytes,
            _ => {
                let text = std::str::from_utf8(&bytes)
                    .map_err(|e| Error::other(format!("invalid UTF-8: {e}")))?;
                return Self::parse(text);
            }
        };
        let (pairs, remainder) = bytes[2..].as_chunks::<2>();
        if !remainder.is_empty() {
            return Err(Error::other("truncated UTF-16 filelist"));
        }
        let units = pairs.iter().copied().map(decode);
        let text: String = char::decode_utf16(units)
            .collect::<Result<_, _>>()
            .map_err(|e| Error::other(format!("invalid UTF-16: {e}")))?;
        Self::parse(&text)
    }

    pub fn parse(text: &str) -> Result<Self> {
        let mut f = FileFilter::default();
        let text = text.strip_prefix('\u{feff}').unwrap_or(text);
        for line in text.split(['\r', '\n']) {
            if line.trim().is_empty() {
                continue;
            }
            if let Some(pat) = line.strip_prefix("regex:") {
                let re = Regex::new(&format!("(?i){pat}"))
                    .map_err(|e| Error::other(format!("invalid regex '{pat}': {e}")))?;
                f.regexes.push(re);
            } else {
                f.exact.insert(line.replace('\\', "/").to_lowercase());
            }
        }
        Ok(f)
    }

    pub fn matches(&self, name: &str) -> bool {
        let name = name.replace('\\', "/");
        self.exact.contains(&name.to_lowercase()) || self.regexes.iter().any(|r| r.is_match(&name))
    }
}

pub struct DownloadConfig {
    pub install_dir: Option<PathBuf>,
    pub file_filter: Option<FileFilter>,
    pub verify_all: bool,
    pub manifest_only: bool,
    pub beta_password: Option<String>,
    pub all_platforms: bool,
    pub all_archs: bool,
    pub all_languages: bool,
    pub engine: EngineConfig,
    pub pool: PoolConfig,
    pub lancache_ip: Option<IpAddr>,
}

#[derive(Clone)]
struct DepotDownloadInfo {
    depot_id: u32,
    app_id: u32,
    manifest_id: u64,
    branch: String,
    install_dir: PathBuf,
    key: DepotKey,
}

pub struct ContentDownloader<'a> {
    steam: Arc<SteamClient>,
    cfg: DownloadConfig,
    accounts: &'a AccountSettingsStore,
    app_info: HashMap<u32, Option<KeyValue>>,
    package_info: HashMap<u32, Option<KeyValue>>,
    app_tokens: HashMap<u32, u64>,
    depot_keys: HashMap<u32, DepotKey>,
    beta_passwords: HashMap<String, Vec<u8>>,
    private_sections: HashMap<(u32, String), KeyValue>,
    cancel: Arc<AtomicBool>,
}

pub fn steam_os() -> &'static str {
    if cfg!(windows) {
        "windows"
    } else if cfg!(target_os = "macos") {
        "macos"
    } else {
        "linux"
    }
}

pub fn steam_arch() -> &'static str {
    if cfg!(target_pointer_width = "64") || std::env::consts::ARCH.contains("64") {
        "64"
    } else {
        "32"
    }
}

type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

impl<'a> ContentDownloader<'a> {
    pub fn new(steam: Arc<SteamClient>, cfg: DownloadConfig, accounts: &'a AccountSettingsStore, cancel: Arc<AtomicBool>) -> Self {
        ContentDownloader {
            steam,
            cfg,
            accounts,
            app_info: HashMap::new(),
            package_info: HashMap::new(),
            app_tokens: HashMap::new(),
            depot_keys: HashMap::new(),
            beta_passwords: HashMap::new(),
            private_sections: HashMap::new(),
            cancel,
        }
    }

    fn config_root(&self) -> PathBuf {
        self.cfg
            .install_dir
            .clone()
            .unwrap_or_else(|| PathBuf::from(DEFAULT_DOWNLOAD_DIR))
    }

    fn app_section(&self, app_id: u32, section: &str) -> Option<&KeyValue> {
        self.app_info.get(&app_id)?.as_ref()?.find(section)
    }

    fn app_name(&self, app_id: u32) -> String {
        self.app_section(app_id, "common")
            .and_then(|c| c.get("name").as_str().map(str::to_string))
            .unwrap_or_default()
    }

    async fn request_app_info(&mut self, app_id: u32, force: bool) -> Result<()> {
        if self.app_info.contains_key(&app_id) && !force {
            return Ok(());
        }
        let (tokens, _, denied) = self.steam.pics_access_tokens(&[app_id], &[]).await?;
        if denied.contains(&app_id) {
            println!("Insufficient privileges to get access token for app {app_id}");
        }
        self.app_tokens.extend(tokens);
        let token = self.app_tokens.get(&app_id).copied().unwrap_or(0);
        let info = self.steam.pics_product_info(&[(app_id, token)], &[]).await?;
        for (id, kv) in info.apps {
            if kv.is_some() {
                println!("Got AppInfo for {id}");
            }
            self.app_info.insert(id, kv);
        }
        Ok(())
    }

    async fn request_package_info(&mut self, ids: &[u32]) -> Result<()> {
        let tokens: HashMap<u32, u64> = self
            .steam
            .licenses()
            .unwrap_or_default()
            .into_iter()
            .filter(|l| l.access_token > 0)
            .map(|l| (l.package_id, l.access_token))
            .collect();
        let missing: Vec<(u32, u64)> = ids
            .iter()
            .filter(|id| !self.package_info.contains_key(id))
            .map(|&id| (id, tokens.get(&id).copied().unwrap_or(0)))
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        let info = self.steam.pics_product_info(&[], &missing).await?;
        self.package_info.extend(info.packages);
        Ok(())
    }

    async fn account_has_access(&mut self, app_id: u32, depot_id: u32, is_app_check: bool) -> Result<bool> {
        let packages: Vec<u32> = if self.steam.is_anonymous() {
            vec![ANON_PACKAGE]
        } else {
            match self.steam.licenses() {
                Some(l) => {
                    let mut ids: Vec<u32> = l.iter().map(|l| l.package_id).collect();
                    ids.sort_unstable();
                    ids.dedup();
                    ids
                }
                None => return Ok(false),
            }
        };
        self.request_package_info(&packages).await?;

        Ok(packages_grant_access(
            packages
                .iter()
                .filter_map(|id| self.package_info.get(id).and_then(|p| p.as_ref())),
            self.app_section(app_id, "common"),
            depot_id,
            is_app_check,
        ))
    }

    fn build_number(&self, app_id: u32, branch: &str) -> u32 {
        if app_id == INVALID_APP_ID {
            return 0;
        }
        self.app_section(app_id, "depots")
            .and_then(|d| d.get("branches").get(branch).get("buildid").as_u32())
            .unwrap_or(0)
    }

    fn depot_proxy_app_id(&self, depot_id: u32, app_id: u32) -> u32 {
        self.app_section(app_id, "depots")
            .and_then(|d| d.get(&depot_id.to_string()).get("depotfromapp").as_u32())
            .unwrap_or(INVALID_APP_ID)
    }

    fn manifest_gid(manifests: &KeyValue, branch: &str) -> Option<u64> {
        let node = manifests.get(branch);
        node.get("gid").as_u64().or_else(|| node.as_u64())
    }

    fn get_depot_manifest<'s>(&'s mut self, depot_id: u32, app_id: u32, branch: &'s str) -> BoxFut<'s, Result<u64>> {
        Box::pin(async move {
            let depot_key = depot_id.to_string();
            let (manifests_missing, from_app, shared_install, gid, has_manifests) = {
                let Some(depots) = self.app_section(app_id, "depots") else {
                    return Ok(INVALID_MANIFEST_ID);
                };
                let child = depots.get(&depot_key);
                if !child.is_valid() {
                    return Ok(INVALID_MANIFEST_ID);
                }
                let manifests = child.get("manifests");
                (
                    !manifests.is_valid(),
                    child.get("depotfromapp").as_u32(),
                    child.get("sharedinstall").as_bool(),
                    Self::manifest_gid(manifests, branch),
                    !manifests.children.is_empty(),
                )
            };

            // Shared depots can rely on their parent app for manifests.
            if manifests_missing && let Some(other) = from_app {
                if other == app_id {
                    println!("App {app_id}, Depot {depot_id} has depotfromapp of {other}!");
                    return Ok(INVALID_MANIFEST_ID);
                }
                self.request_app_info(other, false).await?;
                let next_branch = if shared_install { DEFAULT_BRANCH } else { branch };
                return self.get_depot_manifest(depot_id, other, next_branch).await;
            }

            if !has_manifests {
                return Ok(INVALID_MANIFEST_ID);
            }
            if let Some(gid) = gid {
                return Ok(gid);
            }
            if branch.eq_ignore_ascii_case(DEFAULT_BRANCH) {
                return Ok(INVALID_MANIFEST_ID);
            }

            let Some(password) = self.cfg.beta_password.clone().filter(|p| !p.is_empty()) else {
                println!("Branch {branch} for depot {depot_id} was not found, either it does not exist or it has a password.");
                return Ok(INVALID_MANIFEST_ID);
            };

            if !self.beta_passwords.contains_key(branch) {
                let (res, keys) = self.steam.check_app_beta_password(app_id, &password).await?;
                println!("Retrieved {} beta keys with result: {res}", keys.len());
                self.beta_passwords.extend(keys);
                if !self.beta_passwords.contains_key(branch) {
                    println!("Error: Password was invalid for branch {branch} (or the branch does not exist)");
                    return Ok(INVALID_MANIFEST_ID);
                }
            }

            let cache_key = (app_id, branch.to_string());
            if !self.private_sections.contains_key(&cache_key) {
                let hash = self.beta_passwords[branch].clone();
                let token = self.app_tokens.get(&app_id).copied().unwrap_or(0);
                let (res, section) = self.steam.pics_private_beta(app_id, token, branch, &hash).await?;
                println!("Retrieved private beta depot section for {app_id} with result: {res}");
                self.private_sections
                    .insert(cache_key.clone(), section.unwrap_or_default());
            }
            let section = &self.private_sections[&cache_key];
            let manifests = section.get(&depot_key).get("manifests");
            Ok(Self::manifest_gid(manifests, branch).unwrap_or(INVALID_MANIFEST_ID))
        })
    }

    async fn request_depot_key(&mut self, depot_id: u32, app_id: u32) -> Result<Option<DepotKey>> {
        if let Some(k) = self.depot_keys.get(&depot_id) {
            return Ok(Some(*k));
        }
        for attempt in 0..MAX_DEPOT_KEY_ATTEMPTS {
            if self.cancel.load(Ordering::SeqCst) {
                return Err(Error::Cancelled);
            }
            let (res, key) = self.steam.depot_decryption_key(depot_id, app_id).await?;
            println!("Got depot key for {depot_id} result: {res}");
            if res.is_ok() {
                if let Some(k) = key {
                    self.depot_keys.insert(depot_id, k);
                }
                return Ok(key);
            }
            if !res.is_transient() || attempt + 1 >= MAX_DEPOT_KEY_ATTEMPTS {
                return Ok(None);
            }
            let delay = cdn::jittered_backoff(attempt + 1, Duration::from_secs(1), Duration::from_secs(30));
            println!("Retrying depot key for {depot_id} in {:.1}s...", delay.as_secs_f64());
            sleep_or_cancel(delay, &self.cancel).await?;
        }
        Ok(None)
    }

    fn create_directories(&self, depot_id: u32, version: u32) -> Result<PathBuf> {
        let dir = match &self.cfg.install_dir {
            Some(d) => d.clone(),
            None => Path::new(DEFAULT_DOWNLOAD_DIR)
                .join(depot_id.to_string())
                .join(version.to_string()),
        };
        fs::create_dir_all(dir.join(CONFIG_DIR).join("staging"))
            .map_err(|e| Error::other(format!("Unable to create install directories: {e}")))?;
        Ok(dir)
    }

    async fn get_depot_info(&mut self, depot_id: u32, app_id: u32, mut manifest_id: u64, branch: &str) -> Result<Option<DepotDownloadInfo>> {
        if app_id != INVALID_APP_ID {
            self.request_app_info(app_id, false).await?;
        }
        if !self.account_has_access(app_id, depot_id, false).await? {
            println!("Depot {depot_id} is not available from this account.");
            return Ok(None);
        }

        let mut branch = depot_effective_branch(self.app_section(app_id, "depots"), depot_id, branch).to_string();
        if manifest_id == INVALID_MANIFEST_ID {
            manifest_id = self.get_depot_manifest(depot_id, app_id, &branch.clone()).await?;
            if manifest_id == INVALID_MANIFEST_ID && !branch.eq_ignore_ascii_case(DEFAULT_BRANCH) {
                println!(
                    "Warning: Depot {depot_id} does not have branch named \"{branch}\". Trying {DEFAULT_BRANCH} branch."
                );
                branch = DEFAULT_BRANCH.to_string();
                manifest_id = self.get_depot_manifest(depot_id, app_id, &branch.clone()).await?;
            }
            if manifest_id == INVALID_MANIFEST_ID {
                println!("Depot {depot_id} missing public subsection or manifest section.");
                return Ok(None);
            }
        }

        let Some(key) = self.request_depot_key(depot_id, app_id).await? else {
            println!("No valid depot key for {depot_id}, unable to download.");
            return Ok(None);
        };

        let version = self.build_number(app_id, &branch);
        let install_dir = self.create_directories(depot_id, version)?;

        // Depots proxied through depotfromapp use the proxy app, unless the app is free to download.
        let mut containing = app_id;
        let proxy = self.depot_proxy_app_id(depot_id, app_id);
        if proxy != INVALID_APP_ID {
            let free = self
                .app_section(app_id, "common")
                .is_some_and(|c| c.get("FreeToDownload").as_bool());
            if !free {
                containing = proxy;
            }
        }

        Ok(Some(DepotDownloadInfo {
            depot_id,
            app_id: containing,
            manifest_id,
            branch,
            install_dir,
            key,
        }))
    }

    #[allow(clippy::too_many_arguments)] // mirrors DepotDownloader's DownloadAppAsync
    pub async fn download_app(
        &mut self,
        app_id: u32,
        mut depot_manifest_ids: Vec<(u32, u64)>,
        branch: &str,
        os: Option<&str>,
        arch: Option<&str>,
        language: Option<&str>,
        low_violence: bool,
        is_ugc: bool,
    ) -> Result<()> {
        self.request_app_info(app_id, false).await?;

        if !self.account_has_access(app_id, app_id, true).await? {
            if !self.steam.is_anonymous() && self.steam.request_free_license(app_id).await.unwrap_or_else(|e| {
                println!("Failed to request FreeOnDemand license for app {app_id}: {e}");
                false
            }) {
                println!("Obtained FreeOnDemand license for app {app_id}");
                self.request_app_info(app_id, true).await?;
            } else {
                return Err(Error::other(format!(
                    "App {app_id} ({}) is not available from this account.",
                    self.app_name(app_id)
                )));
            }
        }

        let has_specific = !depot_manifest_ids.is_empty();
        let mut expected: Vec<u32> = depot_manifest_ids.iter().map(|(d, _)| *d).collect();
        let mut found: Vec<u32> = Vec::new();

        if is_ugc {
            let workshop_depot = self
                .app_section(app_id, "depots")
                .and_then(|d| d.get("workshopdepot").as_u32())
                .unwrap_or(0);
            if workshop_depot != 0 && !expected.contains(&workshop_depot) {
                expected.push(workshop_depot);
                depot_manifest_ids = depot_manifest_ids
                    .into_iter()
                    .map(|(_, m)| (workshop_depot, m))
                    .collect();
            }
            found.extend(expected.iter().copied());
        } else {
            println!("Using app branch: '{branch}'.");
            let os = os.unwrap_or(steam_os());
            let arch = arch.unwrap_or(steam_arch());
            let language = language.unwrap_or("english");
            if let Some(depots) = self.app_section(app_id, "depots") {
                for section in &depots.children {
                    if section.children.is_empty() {
                        continue;
                    }
                    let Ok(id) = section.name.parse::<u32>() else { continue };
                    if has_specific && !expected.contains(&id) {
                        continue;
                    }
                    if !has_specific {
                        let config = section.get("config");
                        if config.is_valid() {
                            let non_empty = |k: &str| config.get(k).as_str().map(str::trim).filter(|v| !v.is_empty());
                            if !self.cfg.all_platforms
                                && let Some(list) = non_empty("oslist")
                                && !list.split(',').any(|o| o == os)
                            {
                                continue;
                            }
                            if !self.cfg.all_archs
                                && let Some(a) = non_empty("osarch")
                                && a != arch
                            {
                                continue;
                            }
                            if !self.cfg.all_languages
                                && let Some(l) = non_empty("language")
                                && l != language
                            {
                                continue;
                            }
                            if !low_violence && config.get("lowviolence").as_bool() {
                                continue;
                            }
                        }
                    }
                    found.push(id);
                    if !has_specific {
                        depot_manifest_ids.push((id, INVALID_MANIFEST_ID));
                    }
                }
            }

            if depot_manifest_ids.is_empty() && !has_specific {
                return Err(Error::other(format!("Couldn't find any depots to download for app {app_id}")));
            }
            let missing: Vec<String> = expected
                .iter()
                .filter(|d| !found.contains(d))
                .map(u32::to_string)
                .collect();
            if !missing.is_empty() {
                return Err(Error::other(format!(
                    "Depot {} not listed for app {app_id}",
                    missing.join(", ")
                )));
            }
        }

        let mut infos = Vec::new();
        for (depot_id, manifest_id) in depot_manifest_ids {
            if let Some(info) = self.get_depot_info(depot_id, app_id, manifest_id, branch).await? {
                infos.push(info);
            }
        }
        println!();

        match self.download_steam3(app_id, infos).await {
            Err(Error::Cancelled) => {
                println!("App {app_id} was not completely downloaded.");
                Err(Error::Cancelled)
            }
            other => other,
        }
    }

    pub async fn download_pubfile(&mut self, app_id: u32, published_file_id: u64) -> Result<()> {
        let mut urls = Vec::new();
        let mut content_ids = Vec::new();
        self.process_published_file(app_id, published_file_id, &mut urls, &mut content_ids)
            .await?;
        for (name, url) in urls {
            self.download_web_file(app_id, &name, &url).await?;
        }
        if !content_ids.is_empty() {
            let ids = content_ids.into_iter().map(|m| (app_id, m)).collect();
            self.download_app(app_id, ids, DEFAULT_BRANCH, None, None, None, false, true)
                .await?;
        }
        Ok(())
    }

    fn process_published_file<'s>(&'s mut self, app_id: u32, id: u64, urls: &'s mut Vec<(String, String)>, content_ids: &'s mut Vec<u64>) -> BoxFut<'s, Result<()>> {
        Box::pin(async move {
            let details = self.steam.published_file_details(app_id, id).await?;
            let file_type = details.file_type();
            if file_type == WORKSHOP_COLLECTION {
                for child in &details.children {
                    self.process_published_file(app_id, child.publishedfileid(), urls, content_ids)
                        .await?;
                }
            } else if SUPPORTED_WORKSHOP_TYPES.contains(&file_type) {
                if !details.file_url().is_empty() {
                    urls.push((details.filename().to_string(), details.file_url().to_string()));
                } else if details.hcontent_file() > 0 {
                    content_ids.push(details.hcontent_file());
                } else {
                    println!("Unable to locate manifest ID for published file {id}");
                }
            } else {
                println!("Published file {id} has unsupported file type {file_type}. Skipping file");
            }
            Ok(())
        })
    }

    pub async fn download_ugc(&mut self, app_id: u32, ugc_id: u64) -> Result<()> {
        let details = if !self.steam.is_anonymous() {
            self.steam.ugc_details(ugc_id).await?
        } else {
            println!("Unable to query UGC details for {ugc_id} from an anonymous account");
            None
        };
        match details.filter(|d| !d.url().is_empty()) {
            Some(d) => self.download_web_file(app_id, d.filename(), d.url()).await,
            None => {
                self.download_app(app_id, vec![(app_id, ugc_id)], DEFAULT_BRANCH, None, None, None, false, true)
                    .await
            }
        }
    }

    async fn download_web_file(&mut self, app_id: u32, file_name: &str, url: &str) -> Result<()> {
        let install_dir = self.create_directories(app_id, 0)?;
        let staging = join_manifest_path(&install_dir.join(CONFIG_DIR).join("staging"), file_name);
        let final_path = join_manifest_path(&install_dir, file_name);
        for p in [&staging, &final_path] {
            if let Some(parent) = p.parent() {
                fs::create_dir_all(parent)?;
            }
        }
        println!("Downloading {file_name}");
        let mut resp = self
            .steam
            .http()
            .get(url)
            .send()
            .await?
            .error_for_status()?;
        {
            let mut f = fs::File::create(&staging)?;
            while let Some(part) = resp.chunk().await? {
                f.write_all(&part)?;
            }
        }
        if final_path.exists() {
            fs::remove_file(&final_path)?;
        }
        fs::rename(&staging, &final_path)?;
        Ok(())
    }

    async fn download_steam3(&mut self, app_id: u32, depots: Vec<DepotDownloadInfo>) -> Result<()> {
        if depots.is_empty() {
            println!("Total downloaded: 0 bytes (0 bytes uncompressed) from 0 depots");
            return Ok(());
        }
        let config_root = self.config_root();
        fs::create_dir_all(config_root.join(CONFIG_DIR))?;
        let mut depot_config = DepotConfigStore::load(config_root.join(CONFIG_DIR).join("depot.config"))?;

        let pool = CdnPool::new(
            self.steam.clone(),
            app_id,
            self.cfg.pool.clone(),
            self.accounts,
            self.cfg.lancache_ip,
        )
        .await?;
        tracing::debug!(
            "CDN endpoints: {}",
            pool.endpoints().iter().map(|e| e.label()).collect::<Vec<_>>().join(", ")
        );

        // Fetch all manifests concurrently.
        let mut last_ids = Vec::new();
        for d in &depots {
            let last = depot_config.installed_manifest(d.depot_id).unwrap_or(INVALID_MANIFEST_ID);
            last_ids.push(last);
            if !self.cfg.manifest_only {
                // If we exit early this forces a full validation next run.
                depot_config.set_installed_manifest(d.depot_id, INVALID_MANIFEST_ID);
            }
        }
        if !self.cfg.manifest_only {
            depot_config.save()?;
        }

        struct ManifestPair {
            current: DepotManifest,
            previous: Option<DepotManifest>,
            unchanged: bool,
        }

        let fetches = depots.iter().zip(&last_ids).map(|(d, &last)| {
            let steam = self.steam.clone();
            let pool = pool.clone();
            let anonymous = self.steam.is_anonymous();
            let cancel = self.cancel.clone();
            async move {
                obtain_manifests(&steam, &pool, d, last, anonymous, &cancel)
                    .await
                    .map(|(current, previous, unchanged)| ManifestPair {
                        current,
                        previous,
                        unchanged,
                    })
            }
        });
        let manifests = futures::future::join_all(fetches).await;

        struct Prepared {
            info: DepotDownloadInfo,
            manifest: DepotManifest,
            previous: Option<DepotManifest>,
            unchanged: bool,
        }

        let mut prepared = Vec::with_capacity(depots.len());
        for (info, result) in depots.into_iter().zip(manifests) {
            let pair = result?;
            if self.cancel.load(Ordering::SeqCst) {
                return Err(Error::Cancelled);
            }
            println!(
                "Manifest {} ({}) for depot {}",
                info.manifest_id,
                format_unix_time(pair.current.creation_time),
                info.depot_id
            );
            if self.cfg.manifest_only {
                dump_manifest(&info, &pair.current)?;
                continue;
            }
            let mut manifest = pair.current;
            if let Some(ff) = self.cfg.file_filter.as_ref() {
                manifest.files.retain(|f| ff.matches(&f.name));
            }
            prepared.push(Prepared {
                info,
                manifest,
                previous: pair.previous,
                unchanged: pair.unchanged,
            });
        }
        if self.cfg.manifest_only {
            return Ok(());
        }

        let any_previous = prepared.iter().any(|p| p.previous.is_some());
        let all_names: HashSet<String> = if any_previous && self.cfg.install_dir.is_some() {
            prepared
                .iter()
                .flat_map(|p| p.manifest.files.iter().map(|f| f.name.clone()))
                .collect()
        } else {
            HashSet::new()
        };

        let mut obsolete_per_depot: Vec<Vec<PathBuf>> = Vec::with_capacity(prepared.len());
        for p in &prepared {
            let mut obsolete = Vec::new();
            if let Some(prev) = &p.previous {
                let use_all = self.cfg.install_dir.is_some();
                let local_names: HashSet<&str> = if use_all {
                    HashSet::new()
                } else {
                    p.manifest.files.iter().map(|f| f.name.as_str()).collect()
                };
                for f in &prev.files {
                    let included = self.cfg.file_filter.as_ref().is_none_or(|ff| ff.matches(&f.name));
                    let kept = if use_all {
                        all_names.contains(&f.name)
                    } else {
                        local_names.contains(f.name.as_str())
                    };
                    if !included || kept {
                        continue;
                    }
                    obsolete.push(join_manifest_path(&p.info.install_dir, &f.name));
                }
            }
            obsolete_per_depot.push(obsolete);
        }
        drop(all_names);

        // Writing every depot into one directory: the last depot claims a path.
        if self.cfg.install_dir.is_some() && prepared.len() > 1 {
            let mut claimed: HashSet<String> = HashSet::new();
            for p in prepared.iter_mut().rev() {
                p.manifest.files.retain(|f| !claimed.contains(&f.name));
                for f in &p.manifest.files {
                    claimed.insert(f.name.clone());
                }
            }
        }

        let cpu = rayon::ThreadPoolBuilder::new()
            .num_threads(self.cfg.engine.cpu_threads.max(1))
            .thread_name(|i| format!("chunk-worker-{i}"))
            .build()
            .map_err(|e| Error::other(format!("failed to start worker threads: {e}")))?;

        struct DepotCommit {
            depot_id: u32,
            manifest_id: u64,
            obsolete: Vec<PathBuf>,
        }

        // Plan every file in parallel: create directories, pre-allocate, validate, reuse chunks.
        // Drop manifests as each depot is planned so only chunk jobs remain during download.
        let verify_all = self.cfg.verify_all;
        let verbose = self.cfg.engine.verbose;
        let plan_start = Instant::now();
        let mut tasks = Vec::with_capacity(prepared.len());
        let mut commits = Vec::with_capacity(prepared.len());
        for (p, obsolete) in prepared.into_iter().zip(obsolete_per_depot) {
            let install_dir = &p.info.install_dir;
            let staging_dir = install_dir.join(CONFIG_DIR).join("staging");
            for f in p.manifest.files.iter().filter(|f| f.is_dir()) {
                fs::create_dir_all(join_manifest_path(install_dir, &f.name))?;
            }
            let parents: HashSet<PathBuf> = p
                .manifest
                .files
                .iter()
                .filter(|f| !f.is_dir())
                .filter_map(|f| join_manifest_path(install_dir, &f.name).parent().map(Path::to_path_buf))
                .collect();
            for dir in parents {
                fs::create_dir_all(dir)?;
            }

            let old_by_name: HashMap<&str, &FileData> = p
                .previous
                .as_ref()
                .map(|m| m.files.iter().map(|f| (f.name.as_str(), f)).collect())
                .unwrap_or_default();
            let files_ref = &p.manifest.files;
            let unchanged = p.unchanged;
            let planned: Vec<Result<plan::PlannedFile>> = cpu.install(|| {
                files_ref
                    .par_iter()
                    .filter(|f| !f.is_dir())
                    .map(|f| {
                        let old = if unchanged {
                            Some(f)
                        } else {
                            old_by_name.get(f.name.as_str()).copied()
                        };
                        plan_file(install_dir, &staging_dir, f, old, verify_all, verbose)
                    })
                    .collect()
            });
            let mut files = Vec::new();
            for r in planned {
                let pf = r?;
                if !pf.needed.is_empty() {
                    files.push(FileTask {
                        display: display_path(&pf.path),
                        path: pf.path,
                        chunks: pf.needed,
                    });
                }
            }
            tasks.push(DepotTask {
                depot: DepotRef {
                    app_id: p.info.app_id,
                    depot_id: p.info.depot_id,
                },
                key: p.info.key,
                files,
            });
            commits.push(DepotCommit {
                depot_id: p.info.depot_id,
                manifest_id: p.info.manifest_id,
                obsolete,
            });
        }
        tracing::debug!("planned files in {:?}", plan_start.elapsed());

        let stats = engine::run_with_pool(pool, tasks, self.cfg.engine.clone(), cpu, self.cancel.clone()).await?;

        let mut total_c = 0;
        let mut total_u = 0;
        for (c, s) in commits.iter().zip(&stats) {
            for path in &c.obsolete {
                if plan::remove_obsolete_path(path) {
                    println!("Deleted {}", path.display());
                }
            }
            depot_config.set_installed_manifest(c.depot_id, c.manifest_id);
            depot_config.save()?;
            println!(
                "Depot {} - Downloaded {} bytes ({} bytes uncompressed)",
                c.depot_id, s.compressed, s.uncompressed
            );
            total_c += s.compressed;
            total_u += s.uncompressed;
        }
        println!(
            "Total downloaded: {total_c} bytes ({total_u} bytes uncompressed) from {} depots",
            commits.len()
        );
        Ok(())
    }
}

/// Load the previously installed manifest and obtain the requested one (cache or CDN).
/// Returns `(current, previous, unchanged)` where `unchanged` means `current` also serves as `previous`.
async fn obtain_manifests(
    steam: &Arc<SteamClient>,
    pool: &Arc<CdnPool>,
    depot: &DepotDownloadInfo,
    last_manifest_id: u64,
    anonymous: bool,
    cancel: &AtomicBool,
) -> Result<(DepotManifest, Option<DepotManifest>, bool)> {
    println!("Processing depot {}", depot.depot_id);
    let config_dir = depot.install_dir.join(CONFIG_DIR);

    let load = |id: u64, warn: bool| match DepotManifest::load_from_dir(&config_dir, depot.depot_id, id) {
        Ok(m) => m,
        Err(e) => {
            if warn {
                println!("{e}");
            }
            None
        }
    };

    let old = if last_manifest_id != INVALID_MANIFEST_ID {
        load(last_manifest_id, last_manifest_id != depot.manifest_id)
    } else {
        None
    };

    if last_manifest_id == depot.manifest_id
        && let Some(old) = old
    {
        println!("Already have manifest {} for depot {}.", depot.manifest_id, depot.depot_id);
        return Ok((old, None, true));
    }
    if let Some(m) = load(depot.manifest_id, true) {
        println!("Already have manifest {} for depot {}.", depot.manifest_id, depot.depot_id);
        return Ok((m, old, false));
    }

    println!("Downloading depot {} manifest", depot.depot_id);
    let depot_ref = DepotRef {
        app_id: depot.app_id,
        depot_id: depot.depot_id,
    };
    let mut code_time: Option<Instant> = None;
    let mut code = 0u64;
    let mut last_err = None;
    for attempt in 0..MAX_MANIFEST_ATTEMPTS {
        if cancel.load(Ordering::SeqCst) {
            return Err(Error::Cancelled);
        }
        if code == 0 || code_time.is_none_or(|t| t.elapsed() >= Duration::from_secs(5 * 60)) {
            let (res, new_code) = steam
                .manifest_request_code(depot.depot_id, depot.app_id, depot.manifest_id, &depot.branch)
                .await?;
            if !res.is_ok() && res.is_transient() {
                last_err = Some(Error::steam(
                    res,
                    format!("Failed to get manifest request code for depot {}", depot.depot_id),
                ));
                if attempt + 1 < MAX_MANIFEST_ATTEMPTS {
                    let delay = cdn::jittered_backoff(attempt + 1, Duration::from_secs(1), Duration::from_secs(30));
                    println!(
                        "Manifest request code for depot {} returned {res}; retrying in {:.1}s...",
                        depot.depot_id,
                        delay.as_secs_f64()
                    );
                    sleep_or_cancel(delay, cancel).await?;
                    continue;
                }
                break;
            }
            code = new_code;
            code_time = Some(Instant::now());
            if code == 0 {
                println!(
                    "No manifest request code was returned for depot {} from app {}, manifest {}",
                    depot.depot_id, depot.app_id, depot.manifest_id
                );
                if anonymous {
                    println!("Suggestion: Try logging in with -username as old manifests may not be available for anonymous accounts.");
                }
                return Err(Error::other(format!(
                    "Unable to download manifest {} for depot {}",
                    depot.manifest_id, depot.depot_id
                )));
            }
            println!(
                "Got manifest request code for depot {} from app {}, manifest {}, result: {code}",
                depot.depot_id, depot.app_id, depot.manifest_id
            );
        }

        let path = format!("depot/{}/manifest/{}/5/{code}", depot.depot_id, depot.manifest_id);
        match pool.download(depot_ref, &path, None, Vec::new()).await {
            Ok((zip, endpoint)) => {
                let key = depot.key;
                let parsed = tokio::task::spawn_blocking(move || -> Result<DepotManifest> {
                    let mut m = DepotManifest::from_cdn_zip(&zip)?;
                    m.decrypt_filenames(&key)?;
                    Ok(m)
                })
                .await
                .map_err(|e| Error::other(format!("manifest parse task failed: {e}")))?;
                match parsed {
                    Ok(m) => {
                        if let Err(e) = m.save_to_dir(&config_dir) {
                            println!("Warning: failed to cache manifest {}: {e}", depot.manifest_id);
                        }
                        return Ok((m, old, false));
                    }
                    Err(e) => {
                        pool.report_corrupt(endpoint);
                        println!(
                            "Encountered error downloading manifest for depot {} {}: {e}",
                            depot.depot_id, depot.manifest_id
                        );
                        last_err = Some(e);
                    }
                }
            }
            Err(e) => {
                if let Some(code) = e.http_status().filter(|c| matches!(c, 401 | 403 | 404)) {
                    println!(
                        "Encountered {code} for depot manifest {} {}. Aborting.",
                        depot.depot_id, depot.manifest_id
                    );
                    return Err(e);
                }
                println!(
                    "Encountered error downloading depot manifest {} {}: {e}",
                    depot.depot_id, depot.manifest_id
                );
                last_err = Some(e);
            }
        }

        if attempt + 1 < MAX_MANIFEST_ATTEMPTS {
            let delay = cdn::jittered_backoff(attempt + 1, Duration::from_secs(1), Duration::from_secs(30));
            println!(
                "Retrying manifest download for depot {} in {:.1}s...",
                depot.depot_id,
                delay.as_secs_f64()
            );
            sleep_or_cancel(delay, cancel).await?;
        }
    }
    Err(last_err.unwrap_or_else(|| {
        Error::other(format!(
            "Unable to download manifest {} for depot {}",
            depot.manifest_id, depot.depot_id
        ))
    }))
}

fn native_name(name: &str) -> String {
    if cfg!(windows) { name.replace('/', "\\") } else { name.to_string() }
}

fn dump_manifest(depot: &DepotDownloadInfo, manifest: &DepotManifest) -> Result<()> {
    use std::fmt::Write as _;
    let path = depot
        .install_dir
        .join(format!("manifest_{}_{}.txt", depot.depot_id, depot.manifest_id));
    let mut s = String::new();
    let _ = writeln!(s, "Content Manifest for Depot {} ", depot.depot_id);
    let _ = writeln!(s);
    let _ = writeln!(
        s,
        "Manifest ID / date     : {} / {} ",
        depot.manifest_id,
        format_unix_time(manifest.creation_time)
    );
    let _ = writeln!(s, "Total number of files  : {} ", manifest.files.len());
    let _ = writeln!(s, "Total number of chunks : {} ", manifest.unique_chunk_count());
    let _ = writeln!(s, "Total bytes on disk    : {} ", manifest.total_uncompressed);
    let _ = writeln!(s, "Total bytes compressed : {} ", manifest.total_compressed);
    let _ = writeln!(s);
    let _ = writeln!(s);
    let _ = writeln!(s, "          Size Chunks File SHA                                 Flags Name");
    for f in &manifest.files {
        let _ = writeln!(
            s,
            "{:>14} {:>6} {} {:>5x} {}",
            f.size,
            f.chunks.len(),
            hex::encode(&f.hash),
            f.flags,
            native_name(&f.name)
        );
    }
    // StreamWriter.WriteLine uses the platform newline.
    if cfg!(windows) {
        s = s.replace('\n', "\r\n");
    }
    fs::write(&path, s)?;
    println!("Wrote {}", path.display());
    Ok(())
}

/// Detect a Lancache on the local network (see `-use-lancache`).
pub async fn detect_lancache() -> Option<IpAddr> {
    cdn::detect_lancache().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_parent_app_grants_app_access_only() {
        let tool = KeyValue::parse_text(
            br#""appinfo" { "common" { "type" "Tool" "parent" "570" } }"#,
        )
        .unwrap();
        let pkg_parent = KeyValue::parse_text(
            br#""pkg" { "appids" { "0" "570" } "depotids" {} }"#,
        )
        .unwrap();
        let common = tool.find("common");

        assert!(packages_grant_access([&pkg_parent], common, 316570, true));
        assert!(!packages_grant_access([&pkg_parent], common, 571, false));

        let game = KeyValue::parse_text(
            br#""appinfo" { "common" { "type" "Game" "parent" "570" } }"#,
        )
        .unwrap();
        assert!(!packages_grant_access([&pkg_parent], game.find("common"), 316570, true));

        let no_parent = KeyValue::parse_text(
            br#""appinfo" { "common" { "type" "Tool" "parent" "0" } }"#,
        )
        .unwrap();
        assert!(!packages_grant_access([&pkg_parent], no_parent.find("common"), 316570, true));

        let pkg_direct = KeyValue::parse_text(
            br#""pkg" { "appids" { "0" "316570" } "depotids" { "0" "571" } }"#,
        )
        .unwrap();
        assert!(packages_grant_access([&pkg_direct], common, 316570, true));
        assert!(packages_grant_access([&pkg_direct], common, 571, false));

        let free = KeyValue::parse_text(
            br#""appinfo" { "common" { "type" "Tool" "FreeToDownload" "1" } }"#,
        )
        .unwrap();
        assert!(packages_grant_access(std::iter::empty(), free.find("common"), 316570, true));
    }

    #[test]
    fn shared_install_depots_use_public_branch() {
        let app = KeyValue::parse_text(
            br#""appinfo" {
                "depots" {
                    "228988" { "sharedinstall" "2" }
                    "228989" { "sharedinstall" "1" }
                    "1001" { "sharedinstall" "0" }
                    "1002" {}
                }
            }"#,
        )
        .unwrap();
        let depots = app.find("depots");
        assert_eq!(depot_effective_branch(depots, 228988, "public_beta"), DEFAULT_BRANCH);
        assert_eq!(depot_effective_branch(depots, 228989, "public_beta"), DEFAULT_BRANCH);
        assert_eq!(depot_effective_branch(depots, 1001, "public_beta"), "public_beta");
        assert_eq!(depot_effective_branch(depots, 1002, "public_beta"), "public_beta");
        assert_eq!(depot_effective_branch(None, 228988, "public_beta"), "public_beta");
    }

    #[tokio::test]
    async fn sleep_or_cancel_returns_cancelled_immediately() {
        let cancel = AtomicBool::new(true);
        let res = sleep_or_cancel(Duration::from_secs(60), &cancel).await;
        assert!(matches!(res, Err(Error::Cancelled)));
    }
}
