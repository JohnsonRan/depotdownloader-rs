//! Port of DepotDownloader's `ContentDownloader`: resolves apps, branches and depots,
//! fetches manifests and drives the download engine.

mod appmanifest;
pub mod engine;
pub mod fs_opt;
mod language;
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
use crate::depot::manifest::{DepotManifest, FileData, flags as manifest_flags, format_unix_time};
use crate::error::{Error, Result};
use crate::steam::client::SteamClient;
use crate::steam::kv::KeyValue;
use crate::store::{AccountSettingsStore, DepotConfigStore, PendingUpdate, ResumeStore};
use crate::ui;
use engine::{DepotTask, EngineConfig, FileTask};
use plan::{display_path, join_manifest_path, plan_file_with_options};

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
    if !common
        .get("type")
        .as_str()
        .is_some_and(|t| t.eq_ignore_ascii_case("Tool"))
    {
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
        if pkg
            .get("depotids")
            .children
            .iter()
            .any(|c| c.as_u32() == Some(depot_id))
        {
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

fn depot_effective_branch<'a>(
    depots: Option<&KeyValue>,
    depot_id: u32,
    requested: &'a str,
) -> &'a str {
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
    pub languages_only: bool,
    pub engine: EngineConfig,
    pub pool: PoolConfig,
    pub lancache_ip: Option<IpAddr>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectedDepot {
    pub depot_id: u32,
    pub manifest_id: u64,
    pub oslist: Option<String>,
    pub osarch: Option<String>,
    pub language: Option<String>,
    pub low_violence: bool,
    pub shared_install: bool,
    /// Optional DLC content (`config/optionaldlc`), left unticked by Steam.
    pub optional_dlc: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct DepotFilter<'a> {
    pub os: &'a str,
    pub arch: &'a str,
    pub language: &'a str,
    pub all_platforms: bool,
    pub all_archs: bool,
    pub all_languages: bool,
    pub languages_only: bool,
    pub low_violence: bool,
}

fn selected_depot_from_section(
    depot_id: u32,
    manifest_id: u64,
    section: &KeyValue,
) -> SelectedDepot {
    let config = section.get("config");
    let non_empty = |k: &str| {
        config
            .is_valid()
            .then(|| {
                config
                    .get(k)
                    .as_str()
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .map(str::to_string)
            })
            .flatten()
    };
    SelectedDepot {
        depot_id,
        manifest_id,
        oslist: non_empty("oslist"),
        osarch: non_empty("osarch"),
        language: non_empty("language"),
        low_violence: config.is_valid() && config.get("lowviolence").as_bool(),
        shared_install: section.get("sharedinstall").as_bool(),
        optional_dlc: config.is_valid() && config.get("optionaldlc").as_bool(),
    }
}

fn select_depots(
    depots_section: Option<&KeyValue>,
    app_id: u32,
    requested: &[(u32, u64)],
    filter: DepotFilter<'_>,
) -> Result<Vec<SelectedDepot>> {
    if !requested.is_empty() {
        let mut available: HashMap<u32, &KeyValue> = HashMap::new();
        if let Some(depots) = depots_section {
            for section in &depots.children {
                if section.children.is_empty() {
                    continue;
                }
                if let Ok(id) = section.name.parse::<u32>() {
                    available.insert(id, section);
                }
            }
        }
        let mut selected = Vec::with_capacity(requested.len());
        let mut missing = Vec::new();
        for &(depot_id, manifest_id) in requested {
            match available.get(&depot_id) {
                Some(section) => {
                    selected.push(selected_depot_from_section(depot_id, manifest_id, section))
                }
                None => missing.push(depot_id.to_string()),
            }
        }
        if !missing.is_empty() {
            return Err(Error::other(format!(
                "Depot {} not listed for app {app_id}",
                missing.join(", ")
            )));
        }
        return Ok(selected);
    }

    let mut selected = Vec::new();
    if let Some(depots) = depots_section {
        for section in &depots.children {
            if section.children.is_empty() {
                continue;
            }
            let Ok(id) = section.name.parse::<u32>() else {
                continue;
            };
            let depot = selected_depot_from_section(id, INVALID_MANIFEST_ID, section);
            if filter.languages_only && depot.language.is_none() {
                continue;
            }
            if !filter.all_platforms
                && let Some(list) = depot.oslist.as_deref()
                && !list
                    .split(',')
                    .map(str::trim)
                    .any(|o| o.eq_ignore_ascii_case(filter.os))
            {
                continue;
            }
            if !filter.all_archs
                && let Some(a) = depot.osarch.as_deref()
                && !a.eq_ignore_ascii_case(filter.arch)
            {
                continue;
            }
            if !filter.all_languages
                && let Some(l) = depot.language.as_deref()
                && !l.eq_ignore_ascii_case(filter.language)
            {
                continue;
            }
            if !filter.low_violence && depot.low_violence {
                continue;
            }
            // Steam leaves optional DLC unticked; -depot can still request it.
            if depot.optional_dlc {
                continue;
            }
            selected.push(depot);
        }
    }

    if selected.is_empty() {
        return if filter.languages_only {
            Err(Error::other(format!(
                "Couldn't find any language depots for app {app_id}"
            )))
        } else {
            Err(Error::other(format!(
                "Couldn't find any depots to download for app {app_id}"
            )))
        };
    }

    Ok(selected)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum DepotUpdateStatus {
    UpToDate,
    Outdated,
    NotInstalled,
    NoManifest,
}

impl DepotUpdateStatus {
    pub fn label(self) -> &'static str {
        match self {
            Self::UpToDate => "up-to-date",
            Self::Outdated => "outdated",
            Self::NotInstalled => "not-installed",
            Self::NoManifest => "no-manifest",
        }
    }

    pub fn needs_update(self) -> bool {
        matches!(self, Self::Outdated | Self::NotInstalled)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DepotUpdateEntry {
    pub depot_id: u32,
    pub language: Option<String>,
    pub oslist: Option<String>,
    pub osarch: Option<String>,
    pub branch: String,
    pub local_manifest: Option<u64>,
    pub remote_manifest: Option<u64>,
    pub status: DepotUpdateStatus,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateCheckReport {
    pub app_id: u32,
    pub app_name: String,
    pub branch: String,
    pub build_id: u32,
    pub config_path: PathBuf,
    pub config_found: bool,
    pub entries: Vec<DepotUpdateEntry>,
}

fn classify_depot_update(local: Option<u64>, remote: Option<u64>) -> DepotUpdateStatus {
    let local = local.filter(|&id| id != INVALID_MANIFEST_ID);
    let remote = remote.filter(|&id| id != INVALID_MANIFEST_ID);
    match (local, remote) {
        (_, None) => DepotUpdateStatus::NoManifest,
        (None, Some(_)) => DepotUpdateStatus::NotInstalled,
        (Some(l), Some(r)) if l == r => DepotUpdateStatus::UpToDate,
        (Some(_), Some(_)) => DepotUpdateStatus::Outdated,
    }
}

fn format_os_arch(oslist: Option<&str>, osarch: Option<&str>) -> String {
    match (oslist, osarch) {
        (Some(os), Some(arch)) => format!("{os}/{arch}"),
        (Some(os), None) => os.to_string(),
        (None, Some(arch)) => arch.to_string(),
        (None, None) => "-".to_string(),
    }
}

impl UpdateCheckReport {
    pub fn has_updates(&self) -> bool {
        self.entries.iter().any(|e| e.status.needs_update())
    }

    pub fn up_to_date_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| e.status == DepotUpdateStatus::UpToDate)
            .count()
    }

    pub fn outdated_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| e.status == DepotUpdateStatus::Outdated)
            .count()
    }

    pub fn not_installed_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| e.status == DepotUpdateStatus::NotInstalled)
            .count()
    }

    pub fn no_manifest_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| e.status == DepotUpdateStatus::NoManifest)
            .count()
    }

    pub fn language_updates_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| e.language.is_some() && e.status.needs_update())
            .count()
    }

    pub fn format_summary(&self) -> String {
        use std::fmt::Write as _;

        let mut out = String::new();
        if self.app_name.is_empty() {
            let _ = writeln!(
                out,
                "App {} | branch: {} | buildid: {}",
                self.app_id, self.branch, self.build_id
            );
        } else {
            let _ = writeln!(
                out,
                "App {} ({}) | branch: {} | buildid: {}",
                self.app_id, self.app_name, self.branch, self.build_id
            );
        }
        let cfg_state = if self.config_found {
            "found"
        } else {
            "not found"
        };
        let _ = writeln!(out, "Config: {} ({cfg_state})", self.config_path.display());
        let _ = writeln!(out);

        let headers = [
            "Depot",
            "Language",
            "OS/Arch",
            "Branch",
            "Local Manifest",
            "Remote Manifest",
            "Status",
        ];
        let rows: Vec<[String; 7]> = self
            .entries
            .iter()
            .map(|e| {
                [
                    e.depot_id.to_string(),
                    e.language.as_deref().unwrap_or("-").to_string(),
                    format_os_arch(e.oslist.as_deref(), e.osarch.as_deref()),
                    e.branch.clone(),
                    e.local_manifest
                        .map_or_else(|| "-".to_string(), |m| m.to_string()),
                    e.remote_manifest
                        .map_or_else(|| "-".to_string(), |m| m.to_string()),
                    e.status.label().to_string(),
                ]
            })
            .collect();

        let mut widths = headers.map(str::len);
        for row in &rows {
            for (i, cell) in row.iter().enumerate() {
                widths[i] = widths[i].max(cell.len());
            }
        }

        let write_row = |buf: &mut String, cols: &[&str; 7]| {
            let _ = writeln!(
                buf,
                "{:<w0$}  {:<w1$}  {:<w2$}  {:<w3$}  {:<w4$}  {:<w5$}  {}",
                cols[0],
                cols[1],
                cols[2],
                cols[3],
                cols[4],
                cols[5],
                cols[6],
                w0 = widths[0],
                w1 = widths[1],
                w2 = widths[2],
                w3 = widths[3],
                w4 = widths[4],
                w5 = widths[5],
            );
        };

        write_row(&mut out, &headers);
        let sep: Vec<String> = widths.iter().map(|&w| "-".repeat(w)).collect();
        write_row(
            &mut out,
            &[
                &sep[0], &sep[1], &sep[2], &sep[3], &sep[4], &sep[5], &sep[6],
            ],
        );
        for row in &rows {
            write_row(
                &mut out,
                &[
                    &row[0], &row[1], &row[2], &row[3], &row[4], &row[5], &row[6],
                ],
            );
        }

        let _ = writeln!(out);
        let no_manifest = self.no_manifest_count();
        let lang_updates = self.language_updates_count();
        let mut counts = format!(
            "{} up-to-date, {} outdated, {} not-installed",
            self.up_to_date_count(),
            self.outdated_count(),
            self.not_installed_count(),
        );
        if no_manifest > 0 {
            let _ = write!(counts, ", {no_manifest} no-manifest");
        }
        let _ = write!(
            out,
            "Summary: {} depot(s) checked ({counts})",
            self.entries.len()
        );
        if lang_updates > 0 {
            let _ = write!(out, "; {lang_updates} language depot(s) need update");
        }
        let _ = writeln!(out, ".");
        out
    }

    pub fn to_json_pretty(&self) -> Result<String> {
        #[derive(serde::Serialize)]
        struct JsonSummary {
            total: usize,
            up_to_date: usize,
            outdated: usize,
            not_installed: usize,
            no_manifest: usize,
            language_updates: usize,
        }

        #[derive(serde::Serialize)]
        struct JsonDepotEntry<'a> {
            depot_id: u32,
            language: Option<&'a str>,
            oslist: Option<&'a str>,
            osarch: Option<&'a str>,
            branch: &'a str,
            local_manifest: Option<String>,
            remote_manifest: Option<String>,
            status: DepotUpdateStatus,
        }

        #[derive(serde::Serialize)]
        struct JsonUpdateCheckReport<'a> {
            app_id: u32,
            app_name: &'a str,
            branch: &'a str,
            build_id: u32,
            config_path: String,
            config_found: bool,
            has_updates: bool,
            summary: JsonSummary,
            depots: Vec<JsonDepotEntry<'a>>,
        }

        let payload = JsonUpdateCheckReport {
            app_id: self.app_id,
            app_name: &self.app_name,
            branch: &self.branch,
            build_id: self.build_id,
            config_path: self.config_path.to_string_lossy().into_owned(),
            config_found: self.config_found,
            has_updates: self.has_updates(),
            summary: JsonSummary {
                total: self.entries.len(),
                up_to_date: self.up_to_date_count(),
                outdated: self.outdated_count(),
                not_installed: self.not_installed_count(),
                no_manifest: self.no_manifest_count(),
                language_updates: self.language_updates_count(),
            },
            depots: self
                .entries
                .iter()
                .map(|e| JsonDepotEntry {
                    depot_id: e.depot_id,
                    language: e.language.as_deref(),
                    oslist: e.oslist.as_deref(),
                    osarch: e.osarch.as_deref(),
                    branch: &e.branch,
                    local_manifest: e.local_manifest.map(|m| m.to_string()),
                    remote_manifest: e.remote_manifest.map(|m| m.to_string()),
                    status: e.status,
                })
                .collect(),
        };

        serde_json::to_string_pretty(&payload)
            .map_err(|e| Error::other(format!("failed to serialize update check report: {e}")))
    }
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

/// What a committed depot contributes to the app's Steam appmanifest.
struct DepotSummary {
    depot_id: u32,
    manifest_id: u64,
    /// Total size of every file in the manifest.
    size: u64,
    /// Bytes of the files this depot wrote, after other depots claimed shared paths.
    size_on_disk: u64,
    /// The manifest's install script, with `\` separators as Steam records it.
    install_script: Option<String>,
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
    pub fn new(
        steam: Arc<SteamClient>,
        cfg: DownloadConfig,
        accounts: &'a AccountSettingsStore,
        cancel: Arc<AtomicBool>,
    ) -> Self {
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
            ui::status_println(format_args!(
                "Insufficient privileges to get access token for app {app_id}"
            ));
        }
        self.app_tokens.extend(tokens);
        let token = self.app_tokens.get(&app_id).copied().unwrap_or(0);
        let info = self
            .steam
            .pics_product_info(&[(app_id, token)], &[])
            .await?;
        for (id, kv) in info.apps {
            if kv.is_some() {
                ui::status_println(format_args!("Got AppInfo for {id}"));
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

    async fn account_has_access(
        &mut self,
        app_id: u32,
        depot_id: u32,
        is_app_check: bool,
    ) -> Result<bool> {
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

    fn get_depot_manifest<'s>(
        &'s mut self,
        depot_id: u32,
        app_id: u32,
        branch: &'s str,
    ) -> BoxFut<'s, Result<u64>> {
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
                    ui::status_println(format_args!(
                        "App {app_id}, Depot {depot_id} has depotfromapp of {other}!"
                    ));
                    return Ok(INVALID_MANIFEST_ID);
                }
                self.request_app_info(other, false).await?;
                let next_branch = if shared_install {
                    DEFAULT_BRANCH
                } else {
                    branch
                };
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
                ui::status_println(format_args!(
                    "Branch {branch} for depot {depot_id} was not found, either it does not exist or it has a password."
                ));
                return Ok(INVALID_MANIFEST_ID);
            };

            if !self.beta_passwords.contains_key(branch) {
                let (res, keys) = self
                    .steam
                    .check_app_beta_password(app_id, &password)
                    .await?;
                ui::status_println(format_args!(
                    "Retrieved {} beta keys with result: {res}",
                    keys.len()
                ));
                self.beta_passwords.extend(keys);
                if !self.beta_passwords.contains_key(branch) {
                    ui::status_println(format_args!(
                        "Error: Password was invalid for branch {branch} (or the branch does not exist)"
                    ));
                    return Ok(INVALID_MANIFEST_ID);
                }
            }

            let cache_key = (app_id, branch.to_string());
            if !self.private_sections.contains_key(&cache_key) {
                let hash = self.beta_passwords[branch].clone();
                let token = self.app_tokens.get(&app_id).copied().unwrap_or(0);
                let (res, section) = self
                    .steam
                    .pics_private_beta(app_id, token, branch, &hash)
                    .await?;
                ui::status_println(format_args!(
                    "Retrieved private beta depot section for {app_id} with result: {res}"
                ));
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
            let delay =
                cdn::jittered_backoff(attempt + 1, Duration::from_secs(1), Duration::from_secs(30));
            println!(
                "Retrying depot key for {depot_id} in {:.1}s...",
                delay.as_secs_f64()
            );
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

    async fn get_depot_info(
        &mut self,
        depot_id: u32,
        app_id: u32,
        mut manifest_id: u64,
        branch: &str,
    ) -> Result<Option<DepotDownloadInfo>> {
        if app_id != INVALID_APP_ID {
            self.request_app_info(app_id, false).await?;
        }
        if !self.account_has_access(app_id, depot_id, false).await? {
            println!("Depot {depot_id} is not available from this account.");
            return Ok(None);
        }

        let mut branch =
            depot_effective_branch(self.app_section(app_id, "depots"), depot_id, branch)
                .to_string();
        if manifest_id == INVALID_MANIFEST_ID {
            manifest_id = self
                .get_depot_manifest(depot_id, app_id, &branch.clone())
                .await?;
            if manifest_id == INVALID_MANIFEST_ID && !branch.eq_ignore_ascii_case(DEFAULT_BRANCH) {
                println!(
                    "Warning: Depot {depot_id} does not have branch named \"{branch}\". Trying {DEFAULT_BRANCH} branch."
                );
                branch = DEFAULT_BRANCH.to_string();
                manifest_id = self
                    .get_depot_manifest(depot_id, app_id, &branch.clone())
                    .await?;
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

    #[allow(clippy::too_many_arguments)]
    pub async fn check_updates(
        &mut self,
        app_id: u32,
        depot_manifest_ids: Vec<(u32, u64)>,
        branch: &str,
        os: Option<&str>,
        arch: Option<&str>,
        language: Option<&str>,
        low_violence: bool,
    ) -> Result<UpdateCheckReport> {
        self.request_app_info(app_id, false).await?;
        if self.cancel.load(Ordering::SeqCst) {
            return Err(Error::Cancelled);
        }
        if self
            .app_info
            .get(&app_id)
            .and_then(|v| v.as_ref())
            .is_none()
        {
            if self.steam.is_anonymous() {
                ui::status_println(format_args!(
                    "Suggestion: Try logging in with -username or -qr if this app requires account access."
                ));
            }
            return Err(Error::other(format!(
                "Unable to retrieve AppInfo for app {app_id}."
            )));
        }
        self.use_library_app_dir(app_id);

        let language = language.unwrap_or_else(|| {
            language::default_language(
                self.app_section(app_id, "common"),
                self.app_section(app_id, "depots"),
            )
        });
        let selected = select_depots(
            self.app_section(app_id, "depots"),
            app_id,
            &depot_manifest_ids,
            DepotFilter {
                os: os.unwrap_or(steam_os()),
                arch: arch.unwrap_or(steam_arch()),
                language,
                all_platforms: self.cfg.all_platforms,
                all_archs: self.cfg.all_archs,
                all_languages: self.cfg.all_languages,
                languages_only: self.cfg.languages_only,
                low_violence,
            },
        )?;

        let config_path = self.config_root().join(CONFIG_DIR).join("depot.config");
        let config_found = fs::metadata(&config_path).is_ok();
        let depot_config = DepotConfigStore::load(config_path.clone())?;

        let mut entries = Vec::with_capacity(selected.len());
        for sel in selected {
            if self.cancel.load(Ordering::SeqCst) {
                return Err(Error::Cancelled);
            }
            let mut effective_branch =
                depot_effective_branch(self.app_section(app_id, "depots"), sel.depot_id, branch)
                    .to_string();
            let remote = if sel.manifest_id != INVALID_MANIFEST_ID {
                Some(sel.manifest_id)
            } else {
                let mut gid = self
                    .get_depot_manifest(sel.depot_id, app_id, &effective_branch.clone())
                    .await?;
                if gid == INVALID_MANIFEST_ID
                    && !effective_branch.eq_ignore_ascii_case(DEFAULT_BRANCH)
                {
                    effective_branch = DEFAULT_BRANCH.to_string();
                    gid = self
                        .get_depot_manifest(sel.depot_id, app_id, &effective_branch.clone())
                        .await?;
                }
                (gid != INVALID_MANIFEST_ID).then_some(gid)
            };
            let local = depot_config
                .installed_manifest(sel.depot_id)
                .filter(|&id| id != INVALID_MANIFEST_ID);
            let status = classify_depot_update(local, remote);
            entries.push(DepotUpdateEntry {
                depot_id: sel.depot_id,
                language: sel.language,
                oslist: sel.oslist,
                osarch: sel.osarch,
                branch: effective_branch,
                local_manifest: local,
                remote_manifest: remote,
                status,
            });
        }

        if entries
            .iter()
            .all(|e| e.status == DepotUpdateStatus::NoManifest)
        {
            return Err(Error::other(format!(
                "No downloadable manifests found for app {app_id} on branch '{branch}'"
            )));
        }

        Ok(UpdateCheckReport {
            app_id,
            app_name: self.app_name(app_id),
            branch: branch.to_string(),
            build_id: self.build_number(app_id, branch),
            config_path,
            config_found,
            entries,
        })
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
            if !self.steam.is_anonymous()
                && self
                    .steam
                    .request_free_license(app_id)
                    .await
                    .unwrap_or_else(|e| {
                        println!("Failed to request FreeOnDemand license for app {app_id}: {e}");
                        false
                    })
            {
                println!("Obtained FreeOnDemand license for app {app_id}");
                self.request_app_info(app_id, true).await?;
            } else {
                return Err(Error::other(format!(
                    "App {app_id} ({}) is not available from this account.",
                    self.app_name(app_id)
                )));
            }
        }
        if !is_ugc {
            self.use_library_app_dir(app_id);
        }

        if is_ugc {
            let expected: Vec<u32> = depot_manifest_ids.iter().map(|(d, _)| *d).collect();
            let workshop_depot = self
                .app_section(app_id, "depots")
                .and_then(|d| d.get("workshopdepot").as_u32())
                .unwrap_or(0);
            if workshop_depot != 0 && !expected.contains(&workshop_depot) {
                depot_manifest_ids = depot_manifest_ids
                    .into_iter()
                    .map(|(_, m)| (workshop_depot, m))
                    .collect();
            }
        }
        let mut library = None;
        let mut shared_depots = Vec::new();
        let mut library_language = String::new();
        if !is_ugc {
            println!("Using app branch: '{branch}'.");
            let language = language.unwrap_or_else(|| {
                let lang = language::default_language(
                    self.app_section(app_id, "common"),
                    self.app_section(app_id, "depots"),
                );
                if !self.cfg.all_languages && depot_manifest_ids.is_empty() {
                    println!("Using language: '{lang}'.");
                }
                lang
            });
            library =
                self.steam_library_install(app_id, &depot_manifest_ids, os, arch, low_violence);
            library_language = language.to_ascii_lowercase();
            let selected = select_depots(
                self.app_section(app_id, "depots"),
                app_id,
                &depot_manifest_ids,
                DepotFilter {
                    os: os.unwrap_or(steam_os()),
                    arch: arch.unwrap_or(steam_arch()),
                    language,
                    all_platforms: self.cfg.all_platforms,
                    all_archs: self.cfg.all_archs,
                    all_languages: self.cfg.all_languages,
                    languages_only: self.cfg.languages_only,
                    low_violence,
                },
            )?;
            depot_manifest_ids = Vec::with_capacity(selected.len());
            for s in selected {
                // Steam installs shared redistributables into their own app, not the game folder.
                let from = self.depot_proxy_app_id(s.depot_id, app_id);
                if library.is_some() && s.shared_install && from != INVALID_APP_ID {
                    shared_depots.push((s.depot_id, from));
                } else {
                    depot_manifest_ids.push((s.depot_id, s.manifest_id));
                }
            }
        }

        let mut infos = Vec::new();
        for (depot_id, manifest_id) in depot_manifest_ids {
            if let Some(info) = self
                .get_depot_info(depot_id, app_id, manifest_id, branch)
                .await?
            {
                infos.push(info);
            }
        }
        println!();

        let committed = match self.download_steam3(app_id, infos).await {
            Err(Error::Cancelled) => {
                println!("App {app_id} was not completely downloaded.");
                return Err(Error::Cancelled);
            }
            other => other?,
        };
        if let Some((library, depot_cache)) = library
            && !committed.is_empty()
        {
            self.write_app_manifest(
                app_id,
                branch,
                &library,
                &depot_cache,
                &committed,
                shared_depots,
                library_language,
            );
        }
        Ok(())
    }

    /// The Steam library install this download fills, when it picks the depots Steam itself
    /// would, so that an appmanifest can hand the install over to Steam.
    fn steam_library_install(
        &self,
        app_id: u32,
        requested: &[(u32, u64)],
        os: Option<&str>,
        arch: Option<&str>,
        low_violence: bool,
    ) -> Option<(appmanifest::LibraryInstall, PathBuf)> {
        if self.cfg.manifest_only {
            return None;
        }
        let install = appmanifest::LibraryInstall::find(self.cfg.install_dir.as_deref()?, app_id)?;
        let path = install.manifest_path.display();
        let custom = !requested.is_empty()
            || self.cfg.file_filter.is_some()
            || self.cfg.all_platforms
            || self.cfg.all_archs
            || self.cfg.all_languages
            || self.cfg.languages_only
            || low_violence
            || os.is_some_and(|o| !o.eq_ignore_ascii_case(steam_os()))
            || arch.is_some_and(|a| a != steam_arch());
        if custom {
            println!("Not writing {path}: Steam would install a different set of files.");
            return None;
        }
        if self.steam.is_anonymous() {
            println!("Not writing {path}: Steam needs the owning account, not an anonymous one.");
            return None;
        }
        if install.manifest_path.exists() {
            println!("{path} already exists; leaving the install to Steam.");
            return None;
        }
        if let Some(expected) = self.steam_installdir(app_id)
            && !expected.eq_ignore_ascii_case(&install.folder)
        {
            println!(
                "Warning: Steam names this app's folder '{expected}', but the files go to '{}'. \
                 The appmanifest points Steam at '{}'.",
                install.folder, install.folder
            );
        }
        let Some(root) = appmanifest::steam_root() else {
            println!("Not writing {path}: the Steam client's directory was not found.");
            return None;
        };
        Some((install, root.join("depotcache")))
    }

    /// The folder appinfo names for `app_id` under `steamapps/common`.
    fn steam_installdir(&self, app_id: u32) -> Option<&str> {
        self.app_section(app_id, "config")
            .and_then(|c| c.get("installdir").as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// `-dir <library>/steamapps/common` installs into the app's own folder there, as Steam does.
    fn use_library_app_dir(&mut self, app_id: u32) {
        let Some(dir) = self.cfg.install_dir.as_deref() else {
            return;
        };
        if let Some(app_dir) = appmanifest::library_app_dir(dir, self.steam_installdir(app_id)) {
            println!("Using install directory: '{}'.", app_dir.display());
            self.cfg.install_dir = Some(app_dir);
        }
    }

    /// Write the appmanifest Steam keeps for a fully installed app, after the depot manifests
    /// it refers to. A failure is reported but does not fail the download, which is complete.
    #[allow(clippy::too_many_arguments)]
    fn write_app_manifest(
        &self,
        app_id: u32,
        branch: &str,
        install: &appmanifest::LibraryInstall,
        depot_cache: &Path,
        committed: &[DepotSummary],
        shared_depots: Vec<(u32, u32)>,
        language: String,
    ) {
        let path = install.manifest_path.display();
        // Steam reads an installed depot's files from its depotcache. Without them it reports
        // the files missing and, on uninstall, deletes the whole folder, so the appmanifest is
        // written only once every manifest is in place.
        let Some(config_dir) = self.cfg.install_dir.as_deref().map(|d| d.join(CONFIG_DIR)) else {
            return;
        };
        for d in committed {
            let placed = DepotManifest::load_from_dir(&config_dir, d.depot_id, d.manifest_id)
                .and_then(|m| {
                    m.ok_or_else(|| {
                        Error::other(format!(
                            "manifest {} of depot {} is not cached",
                            d.manifest_id, d.depot_id
                        ))
                    })
                })
                .and_then(|m| appmanifest::install_depot_manifest(depot_cache, &m));
            if let Err(e) = placed {
                println!("Not writing {path}: {e}");
                return;
            }
        }

        let depots_section = self.app_section(app_id, "depots");
        let dlc_app_id = |depot_id: u32| {
            depots_section
                .and_then(|d| d.get(&depot_id.to_string()).get("dlcappid").as_u32())
                .filter(|&id| id != 0)
        };
        let manifest = appmanifest::AppManifest {
            app_id,
            name: self.app_name(app_id),
            install_dir: install.folder.clone(),
            build_id: self.build_number(app_id, branch),
            last_owner: self.steam.steamid(),
            last_updated: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
            size_on_disk: committed.iter().map(|d| d.size_on_disk).sum(),
            depots: committed
                .iter()
                .map(|d| appmanifest::InstalledDepot {
                    depot_id: d.depot_id,
                    manifest_id: d.manifest_id,
                    size: d.size,
                    dlc_app_id: dlc_app_id(d.depot_id),
                })
                .collect(),
            install_scripts: committed
                .iter()
                .filter_map(|d| Some((d.depot_id, d.install_script.clone()?)))
                .collect(),
            shared_depots,
            language,
            beta_key: (!branch.eq_ignore_ascii_case(DEFAULT_BRANCH)).then(|| branch.to_string()),
        };
        match manifest.write_new(&install.manifest_path) {
            Ok(true) => println!("Wrote {path}. Restart Steam to see the app as installed."),
            Ok(false) => println!("{path} already exists; leaving the install to Steam."),
            Err(e) => println!("Failed to write {path}: {e}"),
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

    fn process_published_file<'s>(
        &'s mut self,
        app_id: u32,
        id: u64,
        urls: &'s mut Vec<(String, String)>,
        content_ids: &'s mut Vec<u64>,
    ) -> BoxFut<'s, Result<()>> {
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
                    urls.push((
                        details.filename().to_string(),
                        details.file_url().to_string(),
                    ));
                } else if details.hcontent_file() > 0 {
                    content_ids.push(details.hcontent_file());
                } else {
                    println!("Unable to locate manifest ID for published file {id}");
                }
            } else {
                println!(
                    "Published file {id} has unsupported file type {file_type}. Skipping file"
                );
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
                self.download_app(
                    app_id,
                    vec![(app_id, ugc_id)],
                    DEFAULT_BRANCH,
                    None,
                    None,
                    None,
                    false,
                    true,
                )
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

    /// Download `depots` and commit them to depot.config, returning what each one installed.
    async fn download_steam3(
        &mut self,
        app_id: u32,
        depots: Vec<DepotDownloadInfo>,
    ) -> Result<Vec<DepotSummary>> {
        if depots.is_empty() {
            println!("Total downloaded: 0 bytes (0 bytes uncompressed) from 0 depots");
            return Ok(Vec::new());
        }
        let config_root = self.config_root();
        fs::create_dir_all(config_root.join(CONFIG_DIR))?;
        let mut depot_config =
            DepotConfigStore::load(config_root.join(CONFIG_DIR).join("depot.config"))?;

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
            pool.endpoints()
                .iter()
                .map(|e| e.label())
                .collect::<Vec<_>>()
                .join(", ")
        );

        let mut resume = ResumeStore::load(config_root.join(CONFIG_DIR).join("resume.config"));

        // Fetch all manifests concurrently.
        let mut last_ids = Vec::new();
        let mut resumed_writes: Vec<Option<HashSet<String>>> = Vec::new();
        for d in &depots {
            let (last, resumed) = trusted_base(
                depot_config.installed_manifest(d.depot_id),
                resume.pending(d.depot_id),
                d.manifest_id,
            );
            let written_files = resumed.map(|p| p.written_files.clone());
            last_ids.push(last);
            resumed_writes.push(written_files.as_ref().map(|w| w.iter().cloned().collect()));
            if !self.cfg.manifest_only {
                // An early exit leaves depot.config invalid, as upstream does; resume.config
                // keeps the manifest the files this run does not touch still hold.
                depot_config.set_installed_manifest(d.depot_id, INVALID_MANIFEST_ID);
                if last == INVALID_MANIFEST_ID {
                    resume.clear(d.depot_id);
                } else {
                    resume.set_pending(
                        d.depot_id,
                        PendingUpdate {
                            from_manifest: last,
                            to_manifest: d.manifest_id,
                            written_files: written_files.unwrap_or_default(),
                        },
                    );
                }
            }
        }
        if !self.cfg.manifest_only {
            resume.save()?;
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
            /// Manifest recorded in resume.config, or `INVALID_MANIFEST_ID` when none is trusted.
            base_manifest: u64,
            /// Files an interrupted run may have written, when this run resumes it.
            resumed_writes: Option<HashSet<String>>,
            /// Total size of the manifest's files, before any file filter.
            full_size: u64,
            install_script: Option<String>,
        }

        let mut prepared = Vec::with_capacity(depots.len());
        let bases = last_ids.into_iter().zip(resumed_writes);
        for ((info, result), (base_manifest, resumed_writes)) in
            depots.into_iter().zip(manifests).zip(bases)
        {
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
            let full_size = manifest.files.iter().map(|f| f.size).sum();
            let install_script = manifest
                .files
                .iter()
                .find(|f| f.flags & manifest_flags::INSTALL_SCRIPT != 0 && !f.is_dir())
                .map(|f| f.name.replace('/', "\\"));
            if let Some(ff) = self.cfg.file_filter.as_ref() {
                manifest.files.retain(|f| ff.matches(&f.name));
            }
            prepared.push(Prepared {
                info,
                manifest,
                previous: pair.previous,
                unchanged: pair.unchanged,
                base_manifest,
                resumed_writes,
                full_size,
                install_script,
            });
        }
        if self.cfg.manifest_only {
            return Ok(Vec::new());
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
                    let included = self
                        .cfg
                        .file_filter
                        .as_ref()
                        .is_none_or(|ff| ff.matches(&f.name));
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
        let summaries: Vec<DepotSummary> = prepared
            .iter()
            .map(|p| DepotSummary {
                depot_id: p.info.depot_id,
                manifest_id: p.info.manifest_id,
                size: p.full_size,
                size_on_disk: p.manifest.files.iter().map(|f| f.size).sum(),
                install_script: p.install_script.clone(),
            })
            .collect();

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
        let mut required_bytes_by_dir: HashMap<PathBuf, u64> = HashMap::new();
        for (p, obsolete) in prepared.into_iter().zip(obsolete_per_depot) {
            let install_dir = &p.info.install_dir;
            let staging_dir = install_dir.join(CONFIG_DIR).join("staging");
            let vol_info = fs_opt::VolumeInfo::probe(install_dir);
            tracing::debug!(
                "depot {} install dir {} on {} (cluster={}B, reflink={}, sparse={}, fallocate={})",
                p.info.depot_id,
                install_dir.display(),
                vol_info.fs_kind.as_str(),
                vol_info.cluster_size,
                vol_info.supports_reflink,
                vol_info.supports_sparse,
                vol_info.supports_fallocate,
            );
            let mut dirs: HashSet<PathBuf> = HashSet::new();
            for f in &p.manifest.files {
                if f.is_dir() {
                    dirs.insert(join_manifest_path(install_dir, &f.name));
                } else if let Some(parent) = join_manifest_path(install_dir, &f.name).parent() {
                    dirs.insert(parent.to_path_buf());
                }
            }
            let mut ancestors: HashSet<PathBuf> = HashSet::new();
            for d in &dirs {
                let mut cur = d.parent();
                while let Some(parent) = cur {
                    if !parent.starts_with(install_dir) || !ancestors.insert(parent.to_path_buf()) {
                        break;
                    }
                    cur = parent.parent();
                }
            }
            for dir in dirs {
                if !ancestors.contains(&dir) {
                    fs::create_dir_all(dir)?;
                }
            }

            let staging_non_empty = fs::read_dir(&staging_dir)
                .ok()
                .and_then(|mut it| it.next())
                .is_some();

            let old_by_name: HashMap<&str, &FileData> = p
                .previous
                .as_ref()
                .map(|m| m.files.iter().map(|f| (f.name.as_str(), f)).collect())
                .unwrap_or_default();
            let files_ref = &p.manifest.files;
            let unchanged = p.unchanged;
            let resumed_writes = p.resumed_writes.as_ref();
            let planned: Vec<Result<(plan::PlannedFile, &str)>> = cpu.install(|| {
                files_ref
                    .par_iter()
                    .filter(|f| !f.is_dir())
                    .map(|f| {
                        let old = if unchanged {
                            Some(f)
                        } else {
                            old_by_name.get(f.name.as_str()).copied()
                        };
                        // The interrupted run may have written these, however far it got.
                        let revalidate = resumed_writes.is_some_and(|written| {
                            written.contains(&f.name) || old.is_some_and(|o| o.hash != f.hash)
                        });
                        plan_file_with_options(
                            install_dir,
                            &staging_dir,
                            f,
                            old,
                            revalidate,
                            verify_all,
                            verbose,
                            staging_non_empty,
                            vol_info,
                        )
                        .map(|pf| (pf, f.name.as_str()))
                    })
                    .collect()
            });
            let mut files = Vec::new();
            // Files this run does not plan (a narrower filter) stay as the interrupted run left them.
            let mut written_files: Vec<String> = match resumed_writes {
                Some(prev) => {
                    let planned_names: HashSet<&str> =
                        files_ref.iter().map(|f| f.name.as_str()).collect();
                    prev.iter()
                        .filter(|name| !planned_names.contains(name.as_str()))
                        .cloned()
                        .collect()
                }
                None => Vec::new(),
            };
            for r in planned {
                let (pf, name) = r?;
                if pf.lazy_create || pf.defer_create {
                    *required_bytes_by_dir
                        .entry(install_dir.to_path_buf())
                        .or_insert(0) += pf.file_size;
                }
                if !pf.needed.is_empty() {
                    if p.base_manifest != INVALID_MANIFEST_ID {
                        written_files.push(name.to_owned());
                    }
                    files.push(FileTask {
                        display: display_path(&pf.path),
                        path: pf.path,
                        chunks: pf.needed,
                        lazy_create: pf.lazy_create,
                        defer_create: pf.defer_create,
                        file_size: pf.file_size,
                        sequential_new: pf.sequential_new,
                        set_executable: pf.set_executable,
                        vol_info,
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
            if p.base_manifest != INVALID_MANIFEST_ID {
                resume.set_pending(
                    p.info.depot_id,
                    PendingUpdate {
                        from_manifest: p.base_manifest,
                        to_manifest: p.info.manifest_id,
                        written_files,
                    },
                );
            }
            commits.push(DepotCommit {
                depot_id: p.info.depot_id,
                manifest_id: p.info.manifest_id,
                obsolete,
            });
        }
        tracing::debug!("planned files in {:?}", plan_start.elapsed());

        for (dir, required) in required_bytes_by_dir {
            if required > 0
                && let Some(avail) = fs_opt::available_disk_space(&dir)
                && avail < required
            {
                return Err(Error::other(format!(
                    "Not enough free disk space in {}: need {}, available {}",
                    dir.display(),
                    ui::format_bytes(required),
                    ui::format_bytes(avail)
                )));
            }
        }

        // Name every file the engine will write before it writes any of them.
        resume.save()?;
        let stats = engine::run_with_pool(
            pool,
            tasks,
            self.cfg.engine.clone(),
            cpu,
            self.cancel.clone(),
        )
        .await?;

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
            resume.clear(c.depot_id);
            println!(
                "Depot {} - Downloaded {} bytes ({} bytes uncompressed)",
                c.depot_id, s.compressed, s.uncompressed
            );
            total_c += s.compressed;
            total_u += s.uncompressed;
        }
        resume.save()?;
        println!(
            "Total downloaded: {total_c} bytes ({total_u} bytes uncompressed) from {} depots",
            commits.len()
        );
        Ok(summaries)
    }
}

/// Pick the manifest the files on disk can be trusted to hold before downloading `target`.
///
/// A committed install wins. Otherwise an unfinished update to the same target is resumed from
/// its starting manifest, returned with it; anything else trusts nothing.
fn trusted_base(
    installed: Option<u64>,
    pending: Option<&PendingUpdate>,
    target: u64,
) -> (u64, Option<&PendingUpdate>) {
    match (installed, pending) {
        (Some(id), _) if id != INVALID_MANIFEST_ID => (id, None),
        (_, Some(p)) if p.to_manifest == target && p.from_manifest != INVALID_MANIFEST_ID => {
            (p.from_manifest, Some(p))
        }
        _ => (INVALID_MANIFEST_ID, None),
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

    let load =
        |id: u64, warn: bool| match DepotManifest::load_from_dir(&config_dir, depot.depot_id, id) {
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
        println!(
            "Already have manifest {} for depot {}.",
            depot.manifest_id, depot.depot_id
        );
        return Ok((old, None, true));
    }
    if let Some(m) = load(depot.manifest_id, true) {
        println!(
            "Already have manifest {} for depot {}.",
            depot.manifest_id, depot.depot_id
        );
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
                .manifest_request_code(
                    depot.depot_id,
                    depot.app_id,
                    depot.manifest_id,
                    &depot.branch,
                )
                .await?;
            if !res.is_ok() && res.is_transient() {
                last_err = Some(Error::steam(
                    res,
                    format!(
                        "Failed to get manifest request code for depot {}",
                        depot.depot_id
                    ),
                ));
                if attempt + 1 < MAX_MANIFEST_ATTEMPTS {
                    let delay = cdn::jittered_backoff(
                        attempt + 1,
                        Duration::from_secs(1),
                        Duration::from_secs(30),
                    );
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
                    println!(
                        "Suggestion: Try logging in with -username as old manifests may not be available for anonymous accounts."
                    );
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

        let path = format!(
            "depot/{}/manifest/{}/5/{code}",
            depot.depot_id, depot.manifest_id
        );
        match pool.download(depot_ref, &path, None, Vec::new()).await {
            Ok((zip, endpoint)) => {
                let key = depot.key;
                let dir_for_save = config_dir.clone();
                let parsed = tokio::task::spawn_blocking(
                    move || -> Result<(DepotManifest, Option<Error>)> {
                        let mut m = DepotManifest::from_cdn_zip(&zip)?;
                        m.decrypt_filenames(&key)?;
                        let save_err = m.save_to_dir(&dir_for_save).err();
                        Ok((m, save_err))
                    },
                )
                .await
                .map_err(|e| Error::other(format!("manifest parse task failed: {e}")))?;
                match parsed {
                    Ok((m, save_err)) => {
                        if let Some(e) = save_err {
                            println!(
                                "Warning: failed to cache manifest {}: {e}",
                                depot.manifest_id
                            );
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
            let delay =
                cdn::jittered_backoff(attempt + 1, Duration::from_secs(1), Duration::from_secs(30));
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
    if cfg!(windows) {
        name.replace('/', "\\")
    } else {
        name.to_string()
    }
}

fn dump_manifest(depot: &DepotDownloadInfo, manifest: &DepotManifest) -> Result<()> {
    use std::fmt::Write as _;
    let path = depot.install_dir.join(format!(
        "manifest_{}_{}.txt",
        depot.depot_id, depot.manifest_id
    ));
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
    let _ = writeln!(
        s,
        "Total number of chunks : {} ",
        manifest.unique_chunk_count()
    );
    let _ = writeln!(
        s,
        "Total bytes on disk    : {} ",
        manifest.total_uncompressed
    );
    let _ = writeln!(s, "Total bytes compressed : {} ", manifest.total_compressed);
    let _ = writeln!(s);
    let _ = writeln!(s);
    let _ = writeln!(
        s,
        "          Size Chunks File SHA                                 Flags Name"
    );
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
        let tool =
            KeyValue::parse_text(br#""appinfo" { "common" { "type" "Tool" "parent" "570" } }"#)
                .unwrap();
        let pkg_parent =
            KeyValue::parse_text(br#""pkg" { "appids" { "0" "570" } "depotids" {} }"#).unwrap();
        let common = tool.find("common");

        assert!(packages_grant_access([&pkg_parent], common, 316570, true));
        assert!(!packages_grant_access([&pkg_parent], common, 571, false));

        let game =
            KeyValue::parse_text(br#""appinfo" { "common" { "type" "Game" "parent" "570" } }"#)
                .unwrap();
        assert!(!packages_grant_access(
            [&pkg_parent],
            game.find("common"),
            316570,
            true
        ));

        let no_parent =
            KeyValue::parse_text(br#""appinfo" { "common" { "type" "Tool" "parent" "0" } }"#)
                .unwrap();
        assert!(!packages_grant_access(
            [&pkg_parent],
            no_parent.find("common"),
            316570,
            true
        ));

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
        assert!(packages_grant_access(
            std::iter::empty(),
            free.find("common"),
            316570,
            true
        ));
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
        assert_eq!(
            depot_effective_branch(depots, 228988, "public_beta"),
            DEFAULT_BRANCH
        );
        assert_eq!(
            depot_effective_branch(depots, 228989, "public_beta"),
            DEFAULT_BRANCH
        );
        assert_eq!(
            depot_effective_branch(depots, 1001, "public_beta"),
            "public_beta"
        );
        assert_eq!(
            depot_effective_branch(depots, 1002, "public_beta"),
            "public_beta"
        );
        assert_eq!(
            depot_effective_branch(None, 228988, "public_beta"),
            "public_beta"
        );
    }

    #[tokio::test]
    async fn sleep_or_cancel_returns_cancelled_immediately() {
        let cancel = AtomicBool::new(true);
        let res = sleep_or_cancel(Duration::from_secs(60), &cancel).await;
        assert!(matches!(res, Err(Error::Cancelled)));
    }

    #[test]
    fn select_depots_filters_languages_only_and_case_insensitive() {
        let app = KeyValue::parse_text(
            br#""appinfo" {
                "depots" {
                    "1001" { "config" { "oslist" "windows" "osarch" "64" } }
                    "1002" { "config" { "oslist" "windows" "language" "english" } }
                    "1003" { "config" { "oslist" "windows" "language" "schinese" } }
                    "1004" { "config" { "oslist" "linux" "language" "japanese" } }
                    "228988" { "sharedinstall" "2" }
                    "branches" { "public" { "buildid" "99" } }
                }
            }"#,
        )
        .unwrap();
        let depots = app.find("depots");

        let all_langs = select_depots(
            depots,
            730,
            &[],
            DepotFilter {
                os: "windows",
                arch: "64",
                language: "english",
                all_platforms: false,
                all_archs: false,
                all_languages: true,
                languages_only: true,
                low_violence: false,
            },
        )
        .unwrap();
        assert_eq!(
            all_langs.iter().map(|d| d.depot_id).collect::<Vec<_>>(),
            vec![1002, 1003]
        );
        assert_eq!(all_langs[0].language.as_deref(), Some("english"));
        assert_eq!(all_langs[1].language.as_deref(), Some("schinese"));

        let specific_lang = select_depots(
            depots,
            730,
            &[],
            DepotFilter {
                os: "windows",
                arch: "64",
                language: "SChinese",
                all_platforms: false,
                all_archs: false,
                all_languages: false,
                languages_only: true,
                low_violence: false,
            },
        )
        .unwrap();
        assert_eq!(
            specific_lang.iter().map(|d| d.depot_id).collect::<Vec<_>>(),
            vec![1003]
        );

        let explicit = select_depots(
            depots,
            730,
            &[(1003, 555), (228988, INVALID_MANIFEST_ID)],
            DepotFilter {
                os: "windows",
                arch: "64",
                language: "english",
                all_platforms: false,
                all_archs: false,
                all_languages: false,
                languages_only: false,
                low_violence: false,
            },
        )
        .unwrap();
        assert_eq!(explicit[0].manifest_id, 555);
        assert_eq!(explicit[0].language.as_deref(), Some("schinese"));
        assert!(explicit[1].shared_install);

        assert!(
            select_depots(
                depots,
                730,
                &[(9999, INVALID_MANIFEST_ID)],
                DepotFilter {
                    os: "windows",
                    arch: "64",
                    language: "english",
                    all_platforms: false,
                    all_archs: false,
                    all_languages: false,
                    languages_only: false,
                    low_violence: false,
                },
            )
            .is_err()
        );

        assert!(
            select_depots(
                depots,
                730,
                &[],
                DepotFilter {
                    os: "macos",
                    arch: "64",
                    language: "english",
                    all_platforms: false,
                    all_archs: false,
                    all_languages: true,
                    languages_only: true,
                    low_violence: false,
                },
            )
            .is_err()
        );
    }

    #[test]
    fn classify_depot_update_covers_all_states() {
        assert_eq!(
            classify_depot_update(Some(10), Some(10)),
            DepotUpdateStatus::UpToDate
        );
        assert_eq!(
            classify_depot_update(Some(10), Some(20)),
            DepotUpdateStatus::Outdated
        );
        assert_eq!(
            classify_depot_update(None, Some(20)),
            DepotUpdateStatus::NotInstalled
        );
        assert_eq!(
            classify_depot_update(Some(INVALID_MANIFEST_ID), Some(20)),
            DepotUpdateStatus::NotInstalled
        );
        assert_eq!(
            classify_depot_update(Some(10), None),
            DepotUpdateStatus::NoManifest
        );
        assert_eq!(
            classify_depot_update(Some(10), Some(INVALID_MANIFEST_ID)),
            DepotUpdateStatus::NoManifest
        );
    }

    #[test]
    fn update_check_report_counts_and_formats_summary() {
        let report = UpdateCheckReport {
            app_id: 730,
            app_name: "Counter-Strike 2".into(),
            branch: "public".into(),
            build_id: 12345,
            config_path: PathBuf::from(".DepotDownloader/depot.config"),
            config_found: true,
            entries: vec![
                DepotUpdateEntry {
                    depot_id: 731,
                    language: None,
                    oslist: Some("windows".into()),
                    osarch: Some("64".into()),
                    branch: "public".into(),
                    local_manifest: Some(100),
                    remote_manifest: Some(100),
                    status: DepotUpdateStatus::UpToDate,
                },
                DepotUpdateEntry {
                    depot_id: 732,
                    language: Some("schinese".into()),
                    oslist: Some("windows".into()),
                    osarch: None,
                    branch: "public".into(),
                    local_manifest: Some(200),
                    remote_manifest: Some(201),
                    status: DepotUpdateStatus::Outdated,
                },
                DepotUpdateEntry {
                    depot_id: 733,
                    language: Some("english".into()),
                    oslist: None,
                    osarch: None,
                    branch: "public".into(),
                    local_manifest: None,
                    remote_manifest: Some(300),
                    status: DepotUpdateStatus::NotInstalled,
                },
            ],
        };

        assert!(report.has_updates());
        assert_eq!(report.up_to_date_count(), 1);
        assert_eq!(report.outdated_count(), 1);
        assert_eq!(report.not_installed_count(), 1);
        assert_eq!(report.language_updates_count(), 2);

        let text = report.format_summary();
        assert!(
            text.contains("App 730 (Counter-Strike 2) | branch: public | buildid: 12345"),
            "{text}"
        );
        assert!(
            text.contains("Config: .DepotDownloader/depot.config (found)"),
            "{text}"
        );
        assert!(text.contains("732"), "{text}");
        assert!(text.contains("schinese"), "{text}");
        assert!(text.contains("windows/64"), "{text}");
        assert!(text.contains("outdated"), "{text}");
        assert!(text.contains("not-installed"), "{text}");
        assert!(
            text.contains("Summary: 3 depot(s) checked (1 up-to-date, 1 outdated, 1 not-installed); 2 language depot(s) need update."),
            "{text}"
        );
    }

    #[test]
    fn update_check_report_serializes_json_with_string_manifests() {
        let large_id = 7_238_901_667_150_908_628u64; // exceeds 2^53 JS safe integer
        let report = UpdateCheckReport {
            app_id: 454650,
            app_name: "Test Game".into(),
            branch: "public".into(),
            build_id: 42,
            config_path: PathBuf::from("depots/.DepotDownloader/depot.config"),
            config_found: false,
            entries: vec![
                DepotUpdateEntry {
                    depot_id: 454651,
                    language: Some("schinese".into()),
                    oslist: Some("windows".into()),
                    osarch: Some("64".into()),
                    branch: "public".into(),
                    local_manifest: None,
                    remote_manifest: Some(large_id),
                    status: DepotUpdateStatus::NotInstalled,
                },
                DepotUpdateEntry {
                    depot_id: 454652,
                    language: Some("english".into()),
                    oslist: Some("windows".into()),
                    osarch: Some("64".into()),
                    branch: "public".into(),
                    local_manifest: Some(large_id),
                    remote_manifest: Some(large_id),
                    status: DepotUpdateStatus::UpToDate,
                },
            ],
        };

        let raw = report.to_json_pretty().unwrap();
        let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(v["app_id"], 454650);
        assert_eq!(v["has_updates"], true);
        assert_eq!(v["config_found"], false);
        assert_eq!(v["summary"]["total"], 2);
        assert_eq!(v["summary"]["up_to_date"], 1);
        assert_eq!(v["summary"]["not_installed"], 1);
        assert_eq!(v["summary"]["language_updates"], 1);
        assert_eq!(v["depots"][0]["status"], "not-installed");
        assert!(v["depots"][0]["local_manifest"].is_null());
        assert_eq!(v["depots"][0]["remote_manifest"], "7238901667150908628");
        assert_eq!(v["depots"][1]["status"], "up-to-date");
        assert_eq!(v["depots"][1]["local_manifest"], "7238901667150908628");
    }

    #[test]
    fn trusted_base_resumes_only_an_update_to_the_same_target() {
        let pending = PendingUpdate {
            from_manifest: 1,
            to_manifest: 2,
            written_files: vec!["a".into()],
        };
        let invalid = Some(INVALID_MANIFEST_ID);
        assert_eq!(trusted_base(Some(7), Some(&pending), 2), (7, None));
        assert_eq!(
            trusted_base(invalid, Some(&pending), 2),
            (1, Some(&pending))
        );
        assert_eq!(trusted_base(None, Some(&pending), 2), (1, Some(&pending)));
        assert_eq!(
            trusted_base(invalid, Some(&pending), 3),
            (INVALID_MANIFEST_ID, None)
        );
        assert_eq!(trusted_base(invalid, None, 2), (INVALID_MANIFEST_ID, None));
    }

    #[test]
    fn select_depots_leaves_optional_dlc_unless_requested() {
        let app = KeyValue::parse_text(
            br#""appinfo" {
                "depots" {
                    "435151" { "config" { "oslist" "windows" } }
                    "717550" { "dlcappid" "717550" "config" { "oslist" "windows" "optionaldlc" "717550" } }
                    "880640" { "dlcappid" "880640" "config" { "oslist" "windows" } }
                }
            }"#,
        )
        .unwrap();
        let filter = DepotFilter {
            os: "windows",
            arch: "64",
            language: "english",
            all_platforms: false,
            all_archs: false,
            all_languages: false,
            languages_only: false,
            low_violence: false,
        };
        let ids = |requested: &[(u32, u64)]| {
            select_depots(app.find("depots"), 435150, requested, filter)
                .unwrap()
                .iter()
                .map(|d| d.depot_id)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&[]), [435151, 880640]);
        assert_eq!(ids(&[(717550, INVALID_MANIFEST_ID)]), [717550]);
    }
}
