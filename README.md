# shared-download

[![Crates.io](https://img.shields.io/crates/v/shared-download.svg)](https://crates.io/crates/shared-download)
[![Docs.rs](https://docs.rs/shared-download/badge.svg)](https://docs.rs/shared-download)
[![CI](https://github.com/icai/nicasa-download/actions/workflows/ci.yml/badge.svg)](https://github.com/icai/nicasa-download/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

A small, reusable Rust download engine. It is shared by [Nicasa](https://github.com/icai/nicasa)
(AI model downloads) and [Persim](https://github.com/icai/persim) (browser downloads),
but has no dependency on either app.

- **Multi-connection by default.** Large files are split into parallel `Range`
  requests. Servers without `Range` support fall back to a single stream.
- **Resumable.** One pre-sized `.part` file plus a tiny `.progress` sidecar;
  segments write directly to their byte ranges, with no full-file reassembly.
- **Host-agnostic UI hooks.** Progress is `(received, total)` bytes and
  cancellation is a closure supplied by the host, so each app keeps its own
  state model.
- **SHA-256 verification** is exposed as a separate function; the retry/delete
  policy stays with the caller.
- **No GPL code.** This is an independent implementation, not a wrapper around
  aria2 or any copyleft downloader.
- **Small dependency set.** `reqwest`, `tokio`, `futures-util` and `sha2`. The
  TLS backend is chosen by the host through Cargo feature unification, so no
  second TLS stack is compiled into an application.

## Install

```toml
[dependencies]
shared-download = "0.1"
```

The default feature set does **not** select a TLS backend. For a standalone
binary, enable exactly one:

```toml
shared-download = { version = "0.1", features = ["tls-rustls"] }
# or
shared-download = { version = "0.1", features = ["tls-native"] }
```

Hosts that already depend on `reqwest` with a TLS backend need do nothing:
Cargo unifies the features and the correct backend is used automatically.

## Usage

```rust,no_run
use std::sync::Arc;
use shared_download::{DownloadRequest, Downloader};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let downloader = Downloader::with_proxy(None)? // or Downloader::new()
        .with_progress(Arc::new(|received, total| {
            println!("{}/{} bytes", received, total.unwrap_or(0));
        }))
        .with_cancel(Arc::new(|| false));

    let mut request = DownloadRequest::new(
        "https://example.com/model.bin",
        "/tmp/model.bin",
    );
    request.user_agent = Some("MyApp/1.0".into());
    request.headers.push(("Referer".into(), "https://example.com/".into()));
    request.connections = 8;

    let outcome = downloader.download(&request).await?;
    println!(
        "saved {} ({} bytes, {} connections, resumed: {})",
        outcome.path.display(),
        outcome.bytes,
        outcome.connections_used,
        outcome.resumed
    );
    Ok(())
}
```

`Downloader::with_proxy` accepts `host[:port]` or `scheme://host[:port]`.
Passing `None` uses no explicit proxy. A cancellation probe returning `true`
stops the transfer with `DownloadError::Cancelled` and leaves the partial files
in place for the next call.

### Checksums

```rust,no_run
use shared_download::verify_sha256;

# fn check(path: &std::path::Path, expected: &str) -> Result<(), String> {
verify_sha256(path, expected) // Err(...) on mismatch
# }
```

`clear_partials(&destination)` removes `.part`, `.progress` and legacy `.partN`
files when a caller wants a clean re-download instead of a resume.

## Behaviour worth knowing

- Files below **4 MiB** skip segmentation: the `Range` probe, extra handshakes
  and resume sidecar cost more than parallelism saves.
- Segments are at least **1 MiB**; `connections` is clamped accordingly.
- Range requests use an HTTP/1.1-only client. HTTP/2 multiplexes all ranges
  onto one connection, which a per-connection CDN throttle can collapse.
- Progress callbacks are aggregated to **256 KiB**; resume offsets are flushed
  every **4 MiB** and at segment completion.
- On success the `.part` file is renamed to the destination atomically, then
  the sidecar files are removed. A cancelled or failed transfer never publishes
  a complete-looking file.
- Older `.partN` layouts are migrated once and then cleaned up.

## Hosts

| Project | Use |
| --- | --- |
| Nicasa | AI model download with percentage progress, cancellation and SHA-256 |
| Persim | Non-Apple browser download fallback; Apple keeps `WKDownload` |

Persim's HLS/DASH pipeline (`.ts` segment fetch, AES-128 decryption, ordering
and MP4 remux) is independent of this crate and is not affected by it.

## Development

```sh
cargo test --features tls-rustls
cargo fmt --check
cargo clippy --all-targets --features tls-rustls -- -D warnings
```

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.
