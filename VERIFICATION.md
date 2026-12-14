# Compatibility and download measurements

## Verified on Windows x86-64

- `tests/upstream.rs` compares the app 1007 / depot 1004 install and cache with
  upstream. Both programs then reuse each other's cache with `-validate` (0 bytes).
  See [README.md](README.md#tests) for the opt-in command.
- App 232330: `-manifest-only` produced byte-identical text for depots 232330
  and 232335. On 232335, UTF-8 and UTF-16LE lists with BOMs selected the same
  two files as upstream (one exact path and one regex).
- Repair: `-validate` removed 11 appended bytes from `srcds.exe` without fetching
  chunks. The resulting installation matched the clean copy. Offline tests also
  cover repeated chunk IDs at different offsets, truncation and delta reuse.
- Not verified live: authenticated/QR login, private branches, Workshop, Lancache,
  non-Windows platforms. The anonymous checks do not establish full CLI parity.

## Download comparison

Windows x86-64, Rust Release `3a66d80` vs SteamRE/DepotDownloader Release
`d4a47ed`. Run both with their default concurrency and the following arguments,
using a new empty directory for every run:

```text
-app 232330 -depot 232335 -manifest 2737560363094559578 -dir <fresh-directory>
```

| Executable | Run 1 | Run 2 | Run 3 | Median |
| --- | ---: | ---: | ---: | ---: |
| Rust | 6.224 s | 5.127 s | 5.058 s | 5.127 s |
| Upstream | 7.033 s | 5.661 s | 8.511 s | 7.033 s |

These are wall times from launch to exit, including login and manifest lookup,
with output redirected to logs. Runs were sequential (Rust first in rounds 1
and 3). The Rust client used eight endpoints. All 154 content files
(242,424,053 bytes) and the three cache files matched byte-for-byte. Empty
staging directories differed. Both clients also accepted the other's cache on
this depot. Timing depends on CDN load and local network conditions; these are
three runs on one depot, not a general speed guarantee. If Steam withdraws
the pinned manifest, use a current manifest ID for both tools.
