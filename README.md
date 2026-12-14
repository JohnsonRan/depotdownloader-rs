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

Requires Rust 1.95 or newer and a native build toolchain (C/C++ compiler and CMake):

```sh
cargo install depotdownloader-rs --locked
```

## Build and run

Use Rust 1.95 or newer and a native build toolchain (C/C++ compiler and CMake).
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

- **Update check:** `-check-updates` compares Steam PICS manifests against `.DepotDownloader/depot.config`
  without downloading files or modifying disk state. It exits `0` when up-to-date, `2` when updates
  are available or not installed locally, and `1` on errors. Combine with `-languages-only` to check
  all language depots (or add `-language NAME` for a single language) and `-json` to emit pure JSON
  on stdout while routing status logs to stderr.
- **Access:** anonymous login only works for content Steam makes available to that account.
  Use `-username NAME` to be prompted for a password, or `-qr` to sign in by QR code.
  `-remember-password` saves a refresh token in `account.config` under the user's
  configuration directory. Keep that file private. `DEPOTDOWNLOADER_CONFIG_DIR`
  overrides the directory.
- **Selection:** `-depot` accepts space-separated IDs. To pin versions, provide
  one `-manifest` ID per depot in the same order. Steam may restrict older manifests.
  Use `-branch NAME` to choose a branch.
- **Destination:** without `-dir`, files go under `depots/<depot>/<build>/`.
  Use a dedicated directory for `-dir`: updates can remove obsolete depot files.
  Rerun the same command after an interruption. Use `-validate` to recheck files
  even if the installed manifest has not changed.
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

## Download settings

`-max-downloads` limits concurrent chunk jobs (default: auto, matching CDN pool
capacity, 48 by default). `-max-servers` limits active CDN endpoints (default 8);
each resolved host/IP pair counts separately. `-max-per-server` sets the base
concurrency per endpoint (default 6; fast endpoints scale up automatically unless
set explicitly). `-prefer-ipv6` prefers IPv6 CDN endpoints over IPv4 (when omitted,
OS DNS resolution order is preserved). Slow requests may be retried on a second
endpoint before the first completes; `-no-hedge` disables this. `-threads` controls
decryption and decompression workers (default: logical CPUs, max 16). See `--help`
for all options.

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
