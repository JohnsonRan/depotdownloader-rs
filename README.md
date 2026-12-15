# depotdownloader-rs

A Rust port of [SteamRE/DepotDownloader](https://github.com/SteamRE/DepotDownloader).
It downloads Steam depots from multiple CDN endpoints in parallel. It uses Steam's
manifest and chunk formats and shares the `.DepotDownloader` installation cache
with the original tool. The Rust binary does not require .NET or the Steam client.

## Install

### Prebuilt binaries (`cargo-binstall` or GitHub Releases)

If you have [`cargo-binstall`](https://github.com/cargo-bins/cargo-binstall), you can install the prebuilt Linux/Windows release archive without compiling locally:

```sh
cargo binstall depotdownloader-rs
```

You can also download the archive for your platform directly from [GitHub Releases](https://github.com/JohnsonRan/depotdownloader-rs/releases).

### From crates.io (compile from source)

Requires Rust 1.100 or newer and a native build toolchain (C/C++ compiler and CMake):

```sh
cargo install depotdownloader-rs --locked
```

## Build and run

Use Rust 1.100 or newer and a native build toolchain (C/C++ compiler and CMake).
The build uses the bundled protobuf definitions; no separate `protoc` is required.

```sh
cargo build --release --locked
./target/release/depotdownloader --help
```

On Windows the executable is `target\release\depotdownloader.exe`. The examples
below assume the executable is on your `PATH`.

```sh
# Steamworks SDK Redistributable: small public download, anonymous login
# Run the second command to check the files and repair damaged chunks.
depotdownloader -app 1007 -dir ./redist
depotdownloader -app 1007 -dir ./redist -validate

# Inspect a depot without downloading its content
depotdownloader -app 232330 -depot 232335 -manifest-only -dir ./manifests

# Fetch only the paths listed in files.txt
depotdownloader -app 232330 -depot 232335 -filelist files.txt -dir ./server

# Check whether any language depots have remote updates without downloading
depotdownloader -app 730 -dir ./cs2 -check-updates -languages-only
depotdownloader -app 730 -dir ./cs2 -check-updates -languages-only -language schinese -json
```

- **Access:** anonymous login only works for content Steam makes available to that account.
  Use `-username NAME` to be prompted for a password, or `-qr` to sign in by QR code.
  `-remember-password` saves a refresh token in `account.config` under the user's
  configuration directory. Keep that file private. `DEPOTDOWNLOADER_CONFIG_DIR`
  overrides the directory.
- **Selection:** `-depot` accepts space-separated IDs. To pin versions, provide
  one `-manifest` ID per depot in the same order. Steam may restrict older manifests.
  Use `-branch NAME` to choose a branch. Language depots follow the system's UI
  language when the app offers it, and english otherwise; `-language english`
  restores upstream's default. Optional DLC that Steam leaves unticked is skipped;
  name its depot with `-depot` to download it.
- **Destination:** without `-dir`, files go under `depots/<depot>/<build>/`.
  Use a dedicated directory for `-dir`: updates can remove obsolete depot files.
  Rerun the same command after an interruption. An interrupted update resumes from
  `.DepotDownloader/resume.config` and rechecks only the files it changes or wrote;
  an interrupted first download rechecks every file already on disk. Use `-validate`
  to recheck files even if the installed manifest has not changed.
- **Steam libraries:** `-dir <library>/steamapps/common` installs into the folder Steam
  itself uses for the app, so Steam finds the files under the name it expects; another
  folder name works but prints a warning. When `-dir` is
  `<library>/steamapps/common/<folder>`, a signed-in `-app` download with the default
  depot selection also writes
  `<library>/steamapps/appmanifest_<appid>.acf`, so Steam treats the app as installed
  after a restart instead of scanning every file. Shared redistributables (`sharedinstall`
  depots) are left to Steam, which installs them under Steamworks Shared. An existing
  appmanifest is never replaced, and `-depot`, file lists, `-all-*`, `-languages-only`,
  `-lowviolence` or another `-os`/`-osarch` skip the file.
- **File lists:** one path or `regex:` pattern per line, matched case-insensitively
  against paths with `/` separators. Use UTF-8 or BOM-marked UTF-16. Patterns use
  [Rust regex syntax](https://docs.rs/regex/latest/regex/#syntax), not .NET syntax.
  An unreadable list or invalid pattern stops the command before login instead of
  silently removing the filter.

Example `files.txt` for depot 232335:

```text
srcds.exe
regex:^bin/x64/.*\.dll$
```

## Parameters added by this port

The upstream parameters work as described in the
[upstream README](https://github.com/SteamRE/DepotDownloader#parameters).
This port adds the parameters below and changes the default of `-max-downloads`.
Run `depotdownloader --help` for the full list.

#### Download engine

Parameter               | Description
----------------------- | -----------
`-max-downloads <#>`    | maximum number of chunks to download concurrently. (default: auto, `-max-servers` × `-max-per-server` limited to 32–64, which gives 48 with the defaults; upstream defaults to 8)
`-max-servers <#>`      | number of CDN endpoints used at the same time. Each resolved host/IP pair counts separately. (default: 8)
`-max-per-server <#>`   | base number of concurrent requests per CDN endpoint. Fast endpoints scale up automatically unless this is set explicitly. (default: 6)
`-cdn <host[,host...]>` | only use these CDN hosts, separated by commas and matched case-insensitively against the hosts Steam returns.
`-no-hedge`             | do not re-request slow chunks from a second CDN endpoint. By default a slow request may be retried on a second endpoint before the first one completes.
`-prefer-ipv6`          | prefer IPv6 CDN endpoints over IPv4. (default: keep the operating system's DNS resolution order)
`-threads <#>`          | number of worker threads for decryption and decompression. (default: number of logical CPUs, at most 16)

#### Update checking

Parameter               | Description
----------------------- | -----------
`-check-updates`        | compare the manifests Steam lists for the selected depots against the local `.DepotDownloader/depot.config`, without downloading files or changing anything on disk. Exits with `0` when everything is up to date, `2` when an update is available or a depot is not installed locally, and `1` on errors. Cannot be combined with `-manifest-only`, `-validate`, `-filelist`, `-pubfile` or `-ugc`.
`-languages-only`       | only select depots that specify a language: all languages, or only the one given with `-language`. Cannot be combined with `-depot`.
`-json`                 | print the `-check-updates` result as JSON on stdout and send status messages to stderr. Requires `-check-updates`.

#### Output

Parameter               | Description
----------------------- | -----------
`-no-progress`          | print periodic status lines instead of a progress bar. The progress bar is only shown when stderr is a terminal.
`-verbose`              | print every validated and finished file.

## Tests

```sh
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

The default tests do not contact Steam. To compare against a trusted upstream
build, set `UPSTREAM_DEPOTDOWNLOADER` to its executable and run the opt-in test:

```powershell
$env:UPSTREAM_DEPOTDOWNLOADER = 'C:\tools\DepotDownloader\DepotDownloader.exe'
cargo test --locked --test upstream -- --ignored
```

This downloads app 1007, depot 1004 twice into temporary directories (about
46 MiB of network traffic and 130 MiB of disk space at the tested version).
It compares the files and caches byte-for-byte and checks that each program
validates the other's installation without downloading chunks. See
[VERIFICATION.md](VERIFICATION.md) for the measured comparison and verification scope.

## License

[GPL-2.0-only](LICENSE), following the upstream DepotDownloader project.
