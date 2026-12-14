use std::fs;
use std::process::Command;

use depotdownloader::store::DepotConfigStore;

#[test]
fn check_updates_rejects_incompatible_flags_before_login() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let list_path = root.join("files.txt");
    fs::write(&list_path, "readme.txt\n").unwrap();
    let list_arg = list_path.to_string_lossy().into_owned();

    let cases: [(&[&str], &str); 8] = [
        (
            &["-app", "1007", "-check-updates", "-manifest-only"],
            "-manifest-only",
        ),
        (
            &["-app", "1007", "-check-updates", "-validate"],
            "-validate",
        ),
        (
            &["-app", "1007", "-check-updates", "-filelist", &list_arg],
            "-filelist",
        ),
        (
            &["-app", "1007", "-check-updates", "-pubfile", "1"],
            "-pubfile",
        ),
        (&["-app", "1007", "-check-updates", "-ugc", "1"], "-ugc"),
        (
            &["-app", "1007", "-languages-only", "-depot", "1004"],
            "-languages-only",
        ),
        (
            &["-app", "1007", "-language", "-check-updates"],
            "-language requires a value",
        ),
        (
            &["-app", "1007", "-dir", "-check-updates"],
            "-dir requires a value",
        ),
    ];

    for (args, needle) in cases {
        let output = Command::new(env!("CARGO_BIN_EXE_depotdownloader"))
            .current_dir(root)
            .env("DEPOTDOWNLOADER_CONFIG_DIR", root)
            .args(args)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert_eq!(
            output.status.code(),
            Some(1),
            "args={args:?} stdout={stdout}"
        );
        assert!(stdout.contains("Error:"), "args={args:?} stdout={stdout}");
        assert!(stdout.contains(needle), "args={args:?} stdout={stdout}");
        assert!(
            !stdout.contains("Connecting to Steam3"),
            "args={args:?} stdout={stdout}"
        );
    }
}

#[test]
fn json_flag_errors_go_to_stderr_and_leave_stdout_empty() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();

    let cases: [&[&str]; 2] = [
        &["-app", "1007", "-json"],
        &["-app", "1007", "-check-updates", "-json", "-validate"],
    ];

    for args in cases {
        let output = Command::new(env!("CARGO_BIN_EXE_depotdownloader"))
            .current_dir(root)
            .env("DEPOTDOWNLOADER_CONFIG_DIR", root)
            .args(args)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(1),
            "args={args:?} stderr={stderr}"
        );
        assert!(
            output.stdout.is_empty(),
            "expected empty stdout for {args:?}, got: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(stderr.contains("Error:"), "args={args:?} stderr={stderr}");
    }
}

#[test]
fn missing_depot_config_load_does_not_create_files() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_dir = dir.path().join(".DepotDownloader");
    let store = DepotConfigStore::load(cfg_dir.join("depot.config")).unwrap();
    assert_eq!(store.installed_manifest(731), None);
    assert!(!cfg_dir.exists());
}
