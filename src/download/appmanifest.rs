//! Steam's `steamapps/appmanifest_<appid>.acf`. The Steam client treats an app as installed only
//! when one exists, so a download into a Steam library writes it; otherwise Steam would scan
//! every file before letting the user play. Steam also needs each installed depot's manifest in
//! its `depotcache`: without them it reports the files missing and, on uninstall, deletes the
//! whole folder.

use std::fmt::Display;
use std::fs;
use std::path::{Component, Path, PathBuf};

use crate::depot::manifest::DepotManifest;
use crate::error::Result;

/// The Steam client's install directory, which holds the `depotcache` shared by all libraries.
pub fn steam_root() -> Option<PathBuf> {
    steam_root_candidates()
        .into_iter()
        .find(|p| p.join("steamapps").is_dir())
}

#[cfg(windows)]
fn steam_root_candidates() -> Vec<PathBuf> {
    use windows_sys::Win32::Foundation::ERROR_SUCCESS;
    use windows_sys::Win32::System::Registry::{HKEY_CURRENT_USER, RRF_RT_REG_SZ, RegGetValueW};

    let wide = |s: &str| s.encode_utf16().chain(Some(0)).collect::<Vec<u16>>();
    let key = wide(r"Software\Valve\Steam");
    let value = wide("SteamPath");
    let mut buf = vec![0u16; 1024];
    let mut len = (buf.len() * 2) as u32;
    let rc = unsafe {
        RegGetValueW(
            HKEY_CURRENT_USER,
            key.as_ptr(),
            value.as_ptr(),
            RRF_RT_REG_SZ,
            std::ptr::null_mut(),
            buf.as_mut_ptr().cast(),
            &mut len,
        )
    };
    if rc != ERROR_SUCCESS {
        return Vec::new();
    }
    let end = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
    vec![PathBuf::from(String::from_utf16_lossy(&buf[..end]))]
}

#[cfg(not(windows))]
fn steam_root_candidates() -> Vec<PathBuf> {
    let Some(home) = std::env::var_os("HOME").map(PathBuf::from) else {
        return Vec::new();
    };
    vec![
        home.join(".steam").join("steam"),
        home.join(".local").join("share").join("Steam"),
        home.join("Library")
            .join("Application Support")
            .join("Steam"),
    ]
}

/// Put `manifest` in Steam's `depotcache`, where Steam reads an installed depot's file list.
/// Without it Steam reports the app's files as missing. An existing copy is left alone.
pub fn install_depot_manifest(depot_cache: &Path, manifest: &DepotManifest) -> Result<()> {
    let path = depot_cache.join(format!(
        "{}_{}.manifest",
        manifest.depot_id, manifest.manifest_id
    ));
    if path.exists() {
        return Ok(());
    }
    fs::create_dir_all(depot_cache)?;
    let tmp = path.with_extension("manifest.tmp");
    fs::write(&tmp, manifest.serialize())?;
    fs::rename(&tmp, &path)?;
    Ok(())
}

/// An install directory laid out as `<library>/steamapps/common/<folder>`.
#[derive(Debug, PartialEq, Eq)]
pub struct LibraryInstall {
    /// `<library>/steamapps/appmanifest_<appid>.acf`.
    pub manifest_path: PathBuf,
    /// The folder under `steamapps/common`, recorded as `installdir`.
    pub folder: String,
}

impl LibraryInstall {
    pub fn find(install_dir: &Path, app_id: u32) -> Option<Self> {
        let dir = std::path::absolute(install_dir).ok()?;
        let folder = dir.file_name()?.to_str()?.to_string();
        let common = dir.parent()?;
        if !is_library_common(common) {
            return None;
        }
        Some(LibraryInstall {
            manifest_path: common.parent()?.join(format!("appmanifest_{app_id}.acf")),
            folder,
        })
    }
}

/// Whether `dir` is a library's `steamapps/common` directory.
fn is_library_common(dir: &Path) -> bool {
    let named = |p: Option<&Path>, name: &str| {
        p.and_then(Path::file_name)
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.eq_ignore_ascii_case(name))
    };
    named(Some(dir), "common") && named(dir.parent(), "steamapps")
}

/// The app folder Steam would use when `dir` is a library's `steamapps/common` directory:
/// `dir/<installdir>`. `installdir` must be a single folder name.
pub fn library_app_dir(dir: &Path, installdir: Option<&str>) -> Option<PathBuf> {
    let name = installdir?.trim();
    let mut parts = Path::new(name).components();
    let single = matches!(
        (parts.next(), parts.next()),
        (Some(Component::Normal(_)), None)
    );
    let dir = std::path::absolute(dir).ok()?;
    (single && is_library_common(&dir)).then(|| dir.join(name))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstalledDepot {
    pub depot_id: u32,
    pub manifest_id: u64,
    /// Total size of the files in the depot's manifest.
    pub size: u64,
    pub dlc_app_id: Option<u32>,
}

/// The fields Steam writes for a fully installed app.
#[derive(Debug, Clone)]
pub struct AppManifest {
    pub app_id: u32,
    pub name: String,
    pub install_dir: String,
    pub build_id: u32,
    /// SteamID64 of the account that owns the install.
    pub last_owner: u64,
    /// Unix time of the download.
    pub last_updated: u64,
    /// Bytes on disk, counting a path that several depots provide once.
    pub size_on_disk: u64,
    pub depots: Vec<InstalledDepot>,
    /// Depot ID and the path of the depot's install script (manifest flag 0x100).
    pub install_scripts: Vec<(u32, String)>,
    /// Depot ID and the app that installs it on Steam's behalf (`depotfromapp`).
    pub shared_depots: Vec<(u32, u32)>,
    pub language: String,
    /// The branch, when it is not `public`.
    pub beta_key: Option<String>,
}

impl AppManifest {
    /// Render in Steam's layout: tab-indented text KeyValues, depots in ascending order.
    pub fn render(&self) -> String {
        let mut v = Vdf::default();
        v.open("AppState");
        v.kv("appid", self.app_id);
        v.kv("universe", 1);
        v.kv("name", &self.name);
        v.kv("StateFlags", 4);
        v.kv("installdir", &self.install_dir);
        v.kv("LastUpdated", self.last_updated);
        v.kv("LastPlayed", 0);
        v.kv("SizeOnDisk", self.size_on_disk);
        v.kv("StagingSize", 0);
        v.kv("buildid", self.build_id);
        v.kv("LastOwner", self.last_owner);
        v.kv("DownloadType", 1);
        v.kv("UpdateResult", 0);
        for key in [
            "BytesToDownload",
            "BytesDownloaded",
            "BytesToStage",
            "BytesStaged",
        ] {
            v.kv(key, 0);
        }
        v.kv("TargetBuildID", self.build_id);
        v.kv("AutoUpdateBehavior", 0);
        v.kv("AllowOtherDownloadsWhileRunning", 0);
        v.kv("ScheduledAutoUpdate", 0);

        let mut depots: Vec<&InstalledDepot> = self.depots.iter().collect();
        depots.sort_by_key(|d| d.depot_id);
        v.open("InstalledDepots");
        for d in depots {
            v.open(&d.depot_id.to_string());
            v.kv("manifest", d.manifest_id);
            v.kv("size", d.size);
            if let Some(dlc) = d.dlc_app_id {
                v.kv("dlcappid", dlc);
            }
            v.close();
        }
        v.close();

        let mut scripts: Vec<&(u32, String)> = self.install_scripts.iter().collect();
        scripts.sort_by_key(|(id, _)| *id);
        if !scripts.is_empty() {
            v.open("InstallScripts");
            for (depot, path) in scripts {
                v.kv(&depot.to_string(), path);
            }
            v.close();
        }

        let mut shared: Vec<&(u32, u32)> = self.shared_depots.iter().collect();
        shared.sort_by_key(|(id, _)| *id);
        if !shared.is_empty() {
            v.open("SharedDepots");
            for (depot, app) in shared {
                v.kv(&depot.to_string(), app);
            }
            v.close();
        }

        for section in ["UserConfig", "MountedConfig"] {
            v.open(section);
            v.kv("language", &self.language);
            if let Some(beta) = &self.beta_key {
                v.kv("BetaKey", beta);
            }
            v.close();
        }
        v.close();
        v.out
    }

    /// Write to `path`, leaving any manifest already there alone. Returns whether it wrote.
    pub fn write_new(&self, path: &Path) -> Result<bool> {
        if path.exists() {
            return Ok(false);
        }
        let tmp = path.with_extension("acf.tmp");
        fs::write(&tmp, self.render())?;
        if path.exists() {
            let _ = fs::remove_file(&tmp);
            return Ok(false);
        }
        fs::rename(&tmp, path)?;
        Ok(true)
    }
}

#[derive(Default)]
struct Vdf {
    out: String,
    depth: usize,
}

impl Vdf {
    fn indent(&mut self) {
        for _ in 0..self.depth {
            self.out.push('\t');
        }
    }

    fn kv(&mut self, key: &str, value: impl Display) {
        self.indent();
        let value = value.to_string();
        self.out
            .push_str(&format!("\"{}\"\t\t\"{}\"\n", escape(key), escape(&value)));
    }

    fn open(&mut self, key: &str) {
        self.indent();
        self.out.push_str(&format!("\"{}\"\n", escape(key)));
        self.indent();
        self.out.push_str("{\n");
        self.depth += 1;
    }

    fn close(&mut self) {
        self.depth -= 1;
        self.indent();
        self.out.push_str("}\n");
    }
}

fn escape(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::steam::kv::KeyValue;

    fn sample() -> AppManifest {
        AppManifest {
            app_id: 435150,
            name: "Divinity: Original Sin 2".into(),
            install_dir: "Divinity Original Sin 2".into(),
            build_id: 9530355,
            last_owner: 76561197960265728,
            last_updated: 1797276215,
            size_on_disk: 63132621322,
            depots: vec![
                InstalledDepot {
                    depot_id: 880640,
                    manifest_id: 5028798400746426703,
                    size: 142,
                    dlc_app_id: Some(880640),
                },
                InstalledDepot {
                    depot_id: 435151,
                    manifest_id: 5526106730905574720,
                    size: 63064987639,
                    dlc_app_id: None,
                },
            ],
            install_scripts: vec![(435151, r"Bin\InstallScript.vdf".into())],
            shared_depots: vec![(229000, 228980), (228988, 228980)],
            language: "schinese".into(),
            beta_key: None,
        }
    }

    #[test]
    fn renders_steams_layout() {
        let text = sample().render();
        assert!(text.starts_with("\"AppState\"\n{\n\t\"appid\"\t\t\"435150\"\n"));
        assert!(text.contains(
            "\t\"InstalledDepots\"\n\t{\n\t\t\"435151\"\n\t\t{\n\t\t\t\"manifest\"\t\t\"5526106730905574720\"\n"
        ));
        assert!(text.ends_with("\t}\n}\n"));
        assert!(!text.contains("BetaKey"));
    }

    #[test]
    fn rendered_manifest_reads_back() {
        let mut m = sample();
        m.beta_key = Some("beta".into());
        let kv = KeyValue::parse_text(m.render().as_bytes()).unwrap();
        assert_eq!(kv.name, "AppState");
        assert_eq!(kv.get("StateFlags").as_u32(), Some(4));
        assert_eq!(kv.get("buildid").as_u32(), Some(9530355));
        assert_eq!(kv.get("TargetBuildID").as_u32(), Some(9530355));
        assert_eq!(kv.get("LastOwner").as_u64(), Some(76561197960265728));
        let depots = kv.get("InstalledDepots");
        let ids: Vec<&str> = depots.children.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(ids, ["435151", "880640"]);
        assert_eq!(depots.get("880640").get("dlcappid").as_u32(), Some(880640));
        assert!(!depots.get("435151").get("dlcappid").is_valid());
        assert_eq!(
            kv.get("InstallScripts").get("435151").as_str(),
            Some(r"Bin\InstallScript.vdf")
        );
        let shared: Vec<&str> = kv
            .get("SharedDepots")
            .children
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(shared, ["228988", "229000"]);
        for section in ["UserConfig", "MountedConfig"] {
            assert_eq!(kv.get(section).get("language").as_str(), Some("schinese"));
            assert_eq!(kv.get(section).get("BetaKey").as_str(), Some("beta"));
        }
    }

    #[test]
    fn finds_steam_library_layout() {
        let root = std::env::temp_dir().join("lib");
        let game = root.join("steamapps").join("common").join("Game");
        assert_eq!(
            LibraryInstall::find(&game, 10),
            Some(LibraryInstall {
                manifest_path: root.join("steamapps").join("appmanifest_10.acf"),
                folder: "Game".into(),
            })
        );
        let upper = root.join("SteamApps").join("Common").join("Game");
        assert!(LibraryInstall::find(&upper, 10).is_some());
        assert_eq!(
            LibraryInstall::find(&root.join("games").join("Game"), 10),
            None
        );
        assert_eq!(
            LibraryInstall::find(&root.join("common").join("Game"), 10),
            None
        );
    }

    #[test]
    fn library_common_dir_gets_the_apps_own_folder() {
        let common = std::env::temp_dir()
            .join("lib")
            .join("steamapps")
            .join("common");
        let game = Some("Divinity Original Sin 2");
        assert_eq!(
            library_app_dir(&common, game),
            Some(common.join("Divinity Original Sin 2"))
        );
        assert_eq!(library_app_dir(&common.join("Other"), game), None);
        assert_eq!(library_app_dir(&std::env::temp_dir(), game), None);
        for bad in [
            None,
            Some(""),
            Some("  "),
            Some("a/b"),
            Some(".."),
            Some("/abs"),
        ] {
            assert_eq!(library_app_dir(&common, bad), None, "{bad:?}");
        }
    }

    #[test]
    fn depot_manifest_lands_in_depotcache_once() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("depotcache");
        let manifest = DepotManifest {
            depot_id: 394361,
            manifest_id: 1793113866903817206,
            creation_time: 1_700_000_000,
            filenames_encrypted: false,
            total_uncompressed: 0,
            total_compressed: 0,
            encrypted_crc: 0,
            files: Vec::new(),
        };
        install_depot_manifest(&cache, &manifest).unwrap();
        let path = cache.join("394361_1793113866903817206.manifest");
        assert_eq!(fs::read(&path).unwrap(), manifest.serialize());
        fs::write(&path, b"steam's own").unwrap();
        install_depot_manifest(&cache, &manifest).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"steam's own");
    }

    #[test]
    fn never_replaces_an_existing_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("appmanifest_435150.acf");
        assert!(sample().write_new(&path).unwrap());
        fs::write(&path, "steam's own").unwrap();
        assert!(!sample().write_new(&path).unwrap());
        assert_eq!(fs::read_to_string(&path).unwrap(), "steam's own");
        assert!(!dir.path().join("appmanifest_435150.acf.tmp").exists());
    }
}
