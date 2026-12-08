//! A small, reusable HTTP download engine.
//!
//! What it gives a host app:
//!   * multi-connection segmented downloads for servers that honor `Range`,
//!     with automatic fallback to a single stream when they do not;
//!   * resumable transfers — partial segments are kept on disk and only the
//!     missing bytes are requested on the next run;
//!   * a byte-based progress callback (`received`, `total`) that either host
//!     can turn into its own UI shape (a percentage for Nicasa's model manager,
//!     a `DownloadItem` row for Persim's downloads page);
//!   * a cancellation *probe* rather than a handle, so each app reuses the
//!     cancel state it already owns;
//!   * SHA-256 verification as a separate step, leaving the policy (delete on
//!     mismatch, retry, etc.) to the caller.
//!
//! The crate is transport-agnostic about TLS: it does not enable a TLS backend.
//! Cargo unions `reqwest` features across the graph, so Nicasa keeps native-tls
//! and Persim keeps rustls without this crate pulling in a second stack. For a
//! standalone build, enable `tls-native` or `tls-rustls`.

mod checksum;
mod engine;

pub use checksum::{sha256_hex, verify_sha256};
pub use engine::{
    clear_partials, DownloadError, DownloadOutcome, DownloadRequest, Downloader, ProgressCallback,
};

/// Reasonable default: enough parallel connections to speed up a large file
/// without hammering a server or opening a socket per megabyte.
pub const DEFAULT_CONNECTIONS: usize = 8;

/// Don't split into segments smaller than this. A 200 KB file downloaded with
/// 8 connections spends more time on TLS handshakes than it saves.
pub const MIN_SEGMENT_BYTES: u64 = 1_048_576;
