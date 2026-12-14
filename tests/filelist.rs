use std::fs;
use std::process::Command;

use depotdownloader::download::FileFilter;

#[test]
fn recognizes_bom_before_first_path_or_regex() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("files.txt");
    let list = "\u{feff}Bin\\音声.dat\r\nregex:^assets/.*\\.png$\r\n";
    for bytes in [
        list.as_bytes().to_vec(),
        list.encode_utf16().flat_map(u16::to_le_bytes).collect(),
        list.encode_utf16().flat_map(u16::to_be_bytes).collect(),
    ] {
        fs::write(&path, bytes).unwrap();
        let filter = FileFilter::load(&path).unwrap();
        assert!(filter.matches("bin/音声.dat"));
        assert!(filter.matches("ASSETS\\logo.PNG"));
        assert!(!filter.matches("assets/logo.jpg"));
    }
    let filter = FileFilter::parse("\u{feff}regex:^bin/").unwrap();
    assert!(filter.matches("bin/runtime.dll"));
}

#[test]
fn invalid_filelist_stops_the_cli_before_login() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("bad-regex"), "ok.txt\nregex:[\n").unwrap();
    fs::write(root.join("bad-utf16"), [0xff, 0xfe, 0x61]).unwrap();
    for file in [None, Some("missing"), Some("bad-regex"), Some("bad-utf16")] {
        // Omit -app so a regression cannot contact Steam.
        let output = Command::new(env!("CARGO_BIN_EXE_depotdownloader"))
            .current_dir(root)
            .env("DEPOTDOWNLOADER_CONFIG_DIR", root)
            .arg("-filelist")
            .args(file)
            .output()
            .unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(!output.status.success());
        assert!(stdout.contains("filelist"), "{stdout}");
        assert!(!stdout.contains("-app not specified"), "{stdout}");
    }
}
