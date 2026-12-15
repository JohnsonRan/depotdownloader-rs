//! Command line handling compatible with DepotDownloader: single-dash, case-insensitive
//! options (`-app 730`), list options (`-depot 1 2 3`) and warnings for unused arguments.
//! `--option` spellings are accepted as well. A value-taking option that is followed by
//! another option (or by nothing) is rejected before anything is read, so `-dir -validate`
//! can never silently fall back to the default directory.

use std::str::FromStr;

pub struct Args {
    raw: Vec<String>,
    consumed: Vec<bool>,
}

fn normalize(arg: &str) -> Option<String> {
    let a = arg.strip_prefix("--").or_else(|| arg.strip_prefix('-'))?;
    Some(a.to_ascii_lowercase())
}

/// Options that must be followed by a value (`-dir <dir>`), without dashes.
/// Used to tell a missing value (`-language -check-updates`) from a value that
/// merely starts with a dash (`-password -hunter2`).
const VALUE_OPTIONS: &[&str] = &[
    "app",
    "beta",
    "betapassword",
    "branch",
    "branchpassword",
    "cdn",
    "cellid",
    "depot",
    "dir",
    "filelist",
    "language",
    "loginid",
    "manifest",
    "max-downloads",
    "max-per-server",
    "max-servers",
    "os",
    "osarch",
    "pass",
    "password",
    "pubfile",
    "threads",
    "ugc",
    "user",
    "username",
];

/// Options that take no value, without dashes.
const FLAG_OPTIONS: &[&str] = &[
    "all-archs",
    "all-languages",
    "all-platforms",
    "check-updates",
    "debug",
    "h",
    "help",
    "json",
    "languages-only",
    "lowviolence",
    "manifest-only",
    "no-hedge",
    "no-mobile",
    "no-progress",
    "prefer-ipv6",
    "qr",
    "remember-password",
    "use-lancache",
    "v",
    "validate",
    "verbose",
    "verify-all",
    "verify_all",
    "version",
];

fn is_known_option(token: &str) -> bool {
    normalize(token)
        .is_some_and(|n| VALUE_OPTIONS.contains(&n.as_str()) || FLAG_OPTIONS.contains(&n.as_str()))
}

impl Args {
    pub fn new(raw: Vec<String>) -> Self {
        let consumed = vec![false; raw.len()];
        Args { raw, consumed }
    }

    pub fn len(&self) -> usize {
        self.raw.len()
    }

    pub fn is_empty(&self) -> bool {
        self.raw.is_empty()
    }

    pub fn raw(&self) -> &[String] {
        &self.raw
    }

    fn index_of(&mut self, name: &str) -> Option<usize> {
        let want = name.trim_start_matches('-').to_ascii_lowercase();
        let idx = self
            .raw
            .iter()
            .position(|a| normalize(a).is_some_and(|n| n == want))?;
        self.consumed[idx] = true;
        Some(idx)
    }

    pub fn has(&mut self, name: &str) -> bool {
        self.index_of(name).is_some()
    }

    /// The value after `name`, or `None` when the option is absent or has no value.
    pub fn get_str(&mut self, name: &str) -> Option<String> {
        self.value_of(name).ok().flatten()
    }

    /// `Ok(Some(value))` when given a value, `Err` when the option is present
    /// without one, `Ok(None)` when the option is absent.
    fn value_of(&mut self, name: &str) -> Result<Option<String>, String> {
        let Some(idx) = self.index_of(name) else {
            return Ok(None);
        };
        match self.raw.get(idx + 1) {
            Some(v) if !is_known_option(v) => {
                let value = v.clone();
                self.consumed[idx + 1] = true;
                Ok(Some(value))
            }
            _ => Err(format!("Error: {name} requires a value")),
        }
    }

    /// Reject value-taking options that were not given a value, e.g. `-dir -validate`
    /// or a trailing `-language`. Checked once before any option is read.
    pub fn validate(&self) -> Result<(), String> {
        for (i, arg) in self.raw.iter().enumerate() {
            let Some(name) = normalize(arg) else { continue };
            if !VALUE_OPTIONS.contains(&name.as_str()) {
                continue;
            }
            if self.raw.get(i + 1).is_none_or(|v| is_known_option(v)) {
                let hint = if name == "language" {
                    " (use -languages-only for all languages)"
                } else {
                    ""
                };
                return Err(format!("Error: {arg} requires a value{hint}"));
            }
        }
        Ok(())
    }

    pub fn get<T: FromStr>(&mut self, name: &str) -> Result<Option<T>, String> {
        match self.get_str(name) {
            None => Ok(None),
            Some(v) => v
                .trim()
                .parse::<T>()
                .map(Some)
                .map_err(|_| format!("Error: invalid value '{v}' for {name}")),
        }
    }

    pub fn get_list<T: FromStr>(&mut self, name: &str) -> Result<Vec<T>, String> {
        let mut out = Vec::new();
        let Some(idx) = self.index_of(name) else {
            return Ok(out);
        };
        let mut i = idx + 1;
        while i < self.raw.len() {
            let v = &self.raw[i];
            if v.starts_with('-') {
                break;
            }
            out.push(
                v.trim()
                    .parse::<T>()
                    .map_err(|_| format!("Error: invalid value '{v}' for {name}"))?,
            );
            self.consumed[i] = true;
            i += 1;
        }
        Ok(out)
    }

    /// Print a warning for every argument nothing looked at.
    pub fn print_unconsumed(&self) {
        let mut any = false;
        for (i, used) in self.consumed.iter().enumerate() {
            if !used {
                any = true;
                eprintln!("Argument #{} {} was not used.", i + 1, self.raw[i]);
            }
        }
        if any {
            eprintln!(
                "Make sure you specified the arguments correctly. Check --help for correct arguments."
            );
            eprintln!();
        }
    }
}

pub fn print_version(extra: bool) {
    crate::ui::status_println(format_args!(
        "DepotDownloader-rs v{}",
        env!("CARGO_PKG_VERSION")
    ));
    if extra {
        crate::ui::status_println(format_args!(
            "Runtime: Rust ({}-{}), {} logical CPUs",
            std::env::consts::OS,
            std::env::consts::ARCH,
            num_cpus::get()
        ));
    }
}

pub fn print_usage() {
    println!();
    println!("Usage: downloading one or all depots for an app:");
    println!("       depotdownloader -app <id> [-depot <id> [-manifest <id>]]");
    println!(
        "                       [-username <username> [-password <password>]] [other options]"
    );
    println!();
    println!("Usage: downloading a workshop item using pubfile id");
    println!(
        "       depotdownloader -app <id> -pubfile <id> [-username <username> [-password <password>]]"
    );
    println!("Usage: downloading a workshop item using ugc id");
    println!(
        "       depotdownloader -app <id> -ugc <id> [-username <username> [-password <password>]]"
    );
    println!();
    println!("Parameters:");
    println!("  -app <#>                 - the AppID to download.");
    println!("  -depot <#>               - the DepotID to download.");
    println!(
        "  -manifest <id>           - manifest id of content to download (requires -depot, default: current for branch)."
    );
    println!(
        "  -branch <branchname>     - download from specified branch if available (default: public)."
    );
    println!("  -branchpassword <pass>   - branch password if applicable.");
    println!(
        "  -all-platforms           - downloads all platform-specific depots when -app is used."
    );
    println!(
        "  -all-archs               - download all architecture-specific depots when -app is used."
    );
    println!(
        "  -os <os>                 - the operating system for which to download the game (windows, macos or linux, default: OS the program is currently running on)"
    );
    println!(
        "  -osarch <arch>           - the architecture for which to download the game (32 or 64, default: the host's architecture)"
    );
    println!(
        "  -all-languages           - download all language-specific depots when -app is used."
    );
    println!(
        "  -language <lang>         - the language for which to download the game (default: the system language if the app offers it, otherwise english)"
    );
    println!("  -lowviolence             - download low violence depots when -app is used.");
    println!();
    println!("  -ugc <#>                 - the UGC ID to download.");
    println!(
        "  -pubfile <#>             - the PublishedFileId to download. (Will automatically resolve to UGC id)"
    );
    println!();
    println!(
        "  -username <user>         - the username of the account to login to for restricted content."
    );
    println!(
        "  -password <pass>         - the password of the account to login to for restricted content."
    );
    println!(
        "  -remember-password       - if set, remember the password for subsequent logins of this user."
    );
    println!(
        "                             use -username <username> -remember-password as login credentials."
    );
    println!(
        "  -qr                      - display a login QR code to be scanned with the Steam mobile app"
    );
    println!(
        "  -no-mobile               - prefer entering a 2FA code instead of prompting to accept in the Steam mobile app"
    );
    println!();
    println!(
        "  -dir <installdir>        - the directory in which to place downloaded files. <library>/steamapps/common uses the app's Steam folder there; under it, also writes Steam's appmanifest."
    );
    println!(
        "  -filelist <file.txt>     - the name of a local file that contains a list of files to download (from the manifest)."
    );
    println!(
        "                             prefix file path with `regex:` if you want to match with regex. each file path should be on their own line."
    );
    println!();
    println!(
        "  -validate                - include checksum verification of files already downloaded"
    );
    println!(
        "  -manifest-only           - downloads a human readable manifest for any depots that would be downloaded."
    );
    println!(
        "  -cellid <#>              - the overridden CellID of the content server to download from."
    );
    println!(
        "  -max-downloads <#>       - maximum number of chunks to download concurrently. (default: auto, matching CDN pool capacity, 48 by default)."
    );
    println!(
        "  -loginid <#>             - a unique 32-bit integer Steam LogonID in decimal, required if running multiple instances of DepotDownloader concurrently."
    );
    println!(
        "  -use-lancache            - forces downloads over the local network via a Lancache instance."
    );
    println!();
    println!("Download engine (Rust port extras):");
    println!(
        "  -max-servers <#>         - CDN endpoints (server x IP) used at the same time. (default: 8)"
    );
    println!(
        "  -max-per-server <#>      - base concurrent requests per CDN endpoint (scales up for fast endpoints unless set explicitly, default: 6)"
    );
    println!("  -cdn <host[,host...]>    - only use these CDN hosts.");
    println!(
        "  -no-hedge                - do not re-request slow chunks from a second CDN endpoint."
    );
    println!(
        "  -prefer-ipv6             - prefer IPv6 CDN endpoints over IPv4 (default: OS preference)."
    );
    println!(
        "  -threads <#>             - worker threads for decryption and decompression. (default: logical CPUs, max 16)"
    );
    println!("  -no-progress             - print periodic status lines instead of a progress bar.");
    println!("  -verbose                 - print every validated and finished file.");
    println!(
        "  -check-updates           - compare remote manifests against local depot.config without downloading (exit 0: up-to-date, 2: updates available, 1: error)."
    );
    println!(
        "  -languages-only          - only select depots that specify a language (defaults to all languages unless -language is given)."
    );
    println!(
        "  -json                    - print -check-updates output as JSON on stdout (status logs go to stderr)."
    );
    println!();
    println!("  -debug                   - enable verbose debug logging.");
    println!("  -V or --version          - print version and runtime.");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &str) -> Args {
        Args::new(s.split_whitespace().map(String::from).collect())
    }

    #[test]
    fn upstream_style() {
        let mut a = args("-APP 730 -depot 731 732 -manifest 1 2 --validate -dir out");
        assert_eq!(a.get::<u32>("-app").unwrap(), Some(730));
        assert_eq!(a.get_list::<u32>("-depot").unwrap(), vec![731, 732]);
        assert_eq!(a.get_list::<u64>("-manifest").unwrap(), vec![1, 2]);
        assert!(a.has("-validate"));
        assert_eq!(a.get_str("-dir").as_deref(), Some("out"));
        assert!(!a.has("-qr"));
        assert!(a.consumed.iter().all(|c| *c));
    }

    #[test]
    fn bad_number() {
        let mut a = args("-app abc");
        assert!(a.get::<u32>("-app").is_err());
    }

    #[test]
    fn option_is_not_swallowed_as_value() {
        let mut a = args("-language -check-updates -dir out");
        assert_eq!(a.get_str("-language"), None);
        assert!(a.has("-language"));
        assert!(a.has("-check-updates"));
        assert_eq!(a.get_str("-dir").as_deref(), Some("out"));
        assert!(a.consumed.iter().all(|c| *c));
    }

    #[test]
    fn missing_value_is_rejected() {
        assert!(args("-language -check-updates").validate().is_err());
        assert!(args("-dir").validate().is_err());
        assert!(args("-dir -validate").validate().is_err());
        assert!(args("-max-downloads -verbose").validate().is_err());
        assert!(
            args("-app 730 -validate -dir out -languages-only")
                .validate()
                .is_ok()
        );
        assert!(args("-depot 1 2 -branch beta").validate().is_ok());
        assert!(args("-password -hunter2").validate().is_ok());
    }

    #[test]
    fn dashed_value_that_is_not_an_option_is_kept() {
        let mut a = args("-password -hunter2");
        assert_eq!(a.get_str("-password").as_deref(), Some("-hunter2"));
    }

    #[test]
    fn prefer_ipv6_replaces_ipv6_flag() {
        let mut a = args("-prefer-ipv6");
        assert!(a.has("-prefer-ipv6"));
        assert!(a.consumed.iter().all(|c| *c));
        assert!(is_known_option("-prefer-ipv6"));
        assert!(!is_known_option("-ipv6"));
    }
}
