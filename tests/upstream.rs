//! Opt-in, live compatibility check. See README.md for setup and network usage.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn download(exe: &Path, dir: &Path, validate: bool) {
    let mut cmd = Command::new(exe);
    // One Windows depot, even on other OSes. Let Steam choose the current public manifest.
    cmd.args(["-app", "1007", "-depot", "1004", "-dir"])
        .arg(dir);
    if validate {
        cmd.arg("-validate");
    }
    let result = cmd.output().unwrap();
    let log = String::from_utf8_lossy(&result.stdout);
    assert!(
        result.status.success(),
        "{cmd:?} failed: {log}\n{}",
        String::from_utf8_lossy(&result.stderr)
    );
    if validate {
        assert!(log.contains("Already have manifest"), "{cmd:?}: {log}");
        assert!(log.contains("Total downloaded: 0 bytes"), "{cmd:?}: {log}");
    }
}

// Compare files, not empty staging directories left behind by upstream.
fn files(dir: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let name = PathBuf::from(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            paths.extend(files(&entry.path()).into_iter().map(|path| name.join(path)));
        } else {
            paths.push(name);
        }
    }
    paths.sort();
    paths
}

#[test]
#[ignore = "requires Steam access and UPSTREAM_DEPOTDOWNLOADER pointing to the upstream executable"]
fn anonymous_download_and_cross_validate() {
    let exe = Path::new(env!("CARGO_BIN_EXE_depotdownloader"));
    let upstream = PathBuf::from(std::env::var_os("UPSTREAM_DEPOTDOWNLOADER").unwrap());
    let temp = tempfile::tempdir().unwrap();
    let rust_dir = temp.path().join("rust");
    let upstream_dir = temp.path().join("upstream");
    download(exe, &rust_dir, false);
    download(&upstream, &upstream_dir, false);

    let paths = files(&rust_dir);
    assert_eq!(paths, files(&upstream_dir));
    assert!(rust_dir.join("steamclient.dll").is_file());
    assert!(rust_dir.join(".DepotDownloader/depot.config").is_file());
    for path in paths {
        assert!(
            fs::read(rust_dir.join(&path)).unwrap() == fs::read(upstream_dir.join(&path)).unwrap(),
            "different bytes in {}",
            path.display()
        );
    }
    download(&upstream, &rust_dir, true);
    download(exe, &upstream_dir, true);
}
