//! Multi-connection segmented download engine.
//!
//! Strategy:
//!   1. Probe the URL with a `Range: bytes=0-0` request. A `206 Partial Content`
//!      with a parseable `Content-Range` means segmented download is possible;
//!      anything else falls back to a single stream.
//!   2. Allocate one sparse `.part` file of the final size. Each segment owns a
//!      disjoint byte range and writes through its own file handle. There is no
//!      "write N segment files, then copy all of them into a final file" pass.
//!   3. A tiny `.progress` file records how many bytes of each segment have
//!      been written. It is refreshed periodically and on segment completion;
//!      legacy `.partN` files from older runs are migrated once.
//!   4. Run segments concurrently. A shared atomic counter aggregates received
//!      bytes; progress callbacks are throttled to `PROGRESS_NOTIFY_BYTES` so a
//!      chunk-heavy stream does not flood the host UI.
//!   5. Rename `.part` to the destination on success, then remove resume state.
//!
//! Cancellation is a probe closure, not a handle: hosts already own their
//! cancel state (Nicasa a `HashSet<String>`, Persim nothing yet) and this way
//! the crate never has to mirror it.

use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use futures_util::StreamExt;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Mutex;

use crate::{DEFAULT_CONNECTIONS, MIN_SEGMENT_BYTES};

/// Don't call the host progress callback for every HTTP chunk. 256 KB is fine
/// grained for a UI percentage even on a multi-gigabyte download.
const PROGRESS_NOTIFY_BYTES: u64 = 256 * 1024;
/// How often a segment's resume offset is persisted. A few writes per segment
/// are enough; crash recovery may repeat at most this much data.
const PROGRESS_PERSIST_BYTES: u64 = 4 * 1024 * 1024;
/// Below this size, the extra Range probe + connection handshakes + resume
/// sidecar cost more than parallelism saves. Use one stream instead.
const SEGMENTATION_THRESHOLD_BYTES: u64 = 4 * 1024 * 1024;

/// `(received_bytes, total_bytes)`. `total` is `None` only for the single-stream
/// fallback when the server sends no `Content-Length`.
pub type ProgressCallback = Arc<dyn Fn(u64, Option<u64>) + Send + Sync>;

/// A probe the engine calls between chunks. Return `true` to abort the transfer.
pub type CancelProbe = Arc<dyn Fn() -> bool + Send + Sync>;

#[derive(Debug, Clone)]
pub struct DownloadRequest {
    pub url: String,
    /// Final destination. A `.part` file and a small `.progress` sidecar are
    /// kept next to it during transfer.
    pub destination: PathBuf,
    /// Desired number of parallel connections. Clamped by `MIN_SEGMENT_BYTES`.
    pub connections: usize,
    /// Extra request headers (e.g. Persim's cookie / referer from a WKDownload).
    pub headers: Vec<(String, String)>,
    pub user_agent: Option<String>,
}

impl DownloadRequest {
    pub fn new(url: impl Into<String>, destination: impl Into<PathBuf>) -> Self {
        Self {
            url: url.into(),
            destination: destination.into(),
            connections: DEFAULT_CONNECTIONS,
            headers: Vec::new(),
            user_agent: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DownloadError {
    /// The transfer was aborted because the cancellation probe returned true.
    Cancelled,
    /// Server response was not successful.
    HttpStatus(u16),
    /// A request / IO / client-build failure, kept as text to avoid leaking a
    /// `reqwest` type into the public API (and its TLS feature union).
    Other(String),
}

impl std::fmt::Display for DownloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => write!(f, "download cancelled"),
            Self::HttpStatus(code) => write!(f, "HTTP status {}", code),
            Self::Other(message) => write!(f, "{}", message),
        }
    }
}

impl std::error::Error for DownloadError {}

/// Result of a completed transfer.
#[derive(Debug, Clone)]
pub struct DownloadOutcome {
    pub path: PathBuf,
    pub bytes: u64,
    /// How many connections were actually used (1 for a non-range server).
    pub connections_used: usize,
    /// True when at least one segment resumed from a previous run.
    pub resumed: bool,
}

#[derive(Clone)]
pub struct Downloader {
    /// Host-default client, used for probes and single-stream fallback.
    client: reqwest::Client,
    /// HTTP/1.1-only client for parallel ranges. HTTP/2 multiplexes every range
    /// onto one connection, which lets a per-connection CDN throttle collapse
    /// the whole segmented transfer.
    http1_client: reqwest::Client,
    progress: Option<ProgressCallback>,
    cancel: Option<CancelProbe>,
}

impl Downloader {
    /// Build a client with the host-chosen TLS backend. Proxy, if any, is set
    /// per request via `DownloadRequest` so one downloader can serve both hosts.
    pub fn new() -> Result<Self, DownloadError> {
        Self::with_proxy(None)
    }

    /// Build a client routed through `endpoint` when present. Accepts the same
    /// forms as Nicasa's settings: `host[:port]` or `scheme://host[:port]`.
    pub fn with_proxy(endpoint: Option<String>) -> Result<Self, DownloadError> {
        let make_client = |http1_only: bool| -> Result<reqwest::Client, DownloadError> {
            let mut builder = reqwest::Client::builder()
                // Bound connection setup so an unreachable host fails fast
                // (and the host can fall back to a mirror) instead of hanging.
                // This does not cap transfer time, so slow/large downloads are
                // unaffected.
                .connect_timeout(std::time::Duration::from_secs(20));
            if let Some(endpoint) = endpoint.as_ref().filter(|value| !value.is_empty()) {
                let url = if endpoint.contains("://") {
                    endpoint.clone()
                } else {
                    format!("http://{}", endpoint)
                };
                let proxy = reqwest::Proxy::all(&url)
                    .map_err(|e| DownloadError::Other(format!("invalid proxy: {}", e)))?;
                builder = builder.proxy(proxy);
            }
            if http1_only {
                builder = builder.http1_only();
            }
            builder
                .build()
                .map_err(|e| DownloadError::Other(format!("failed to build HTTP client: {}", e)))
        };
        Ok(Self {
            client: make_client(false)?,
            http1_client: make_client(true)?,
            progress: None,
            cancel: None,
        })
    }

    pub fn with_progress(mut self, cb: ProgressCallback) -> Self {
        self.progress = Some(cb);
        self
    }

    pub fn with_cancel(mut self, probe: CancelProbe) -> Self {
        self.cancel = Some(probe);
        self
    }

    fn is_cancelled(&self) -> bool {
        self.cancel.as_ref().map(|probe| probe()).unwrap_or(false)
    }

    fn build_request(
        &self,
        client: &reqwest::Client,
        request: &DownloadRequest,
    ) -> Result<reqwest::RequestBuilder, DownloadError> {
        let mut builder = client.get(&request.url);
        if let Some(agent) = &request.user_agent {
            builder = builder.header(reqwest::header::USER_AGENT, agent);
        }
        for (key, value) in &request.headers {
            builder = builder.header(key, value);
        }
        Ok(builder)
    }

    /// Probe server support for byte ranges. Returns `(total, final_url)`: the
    /// total size from `Content-Range`, plus the URL after following redirects.
    ///
    /// Reusing `final_url` for every segment matters for hosts like Hugging
    /// Face: the original `resolve/main/...` URL 302s to a signed CDN URL, and
    /// hitting it once per connection means N redirects plus N resolver
    /// requests — both slower and a quick way to hit the shared resolver
    /// quota (HTTP 429). The signed CDN URL stays valid far longer than a
    /// single transfer, and each resume re-probes into a fresh one.
    async fn probe_range(&self, request: &DownloadRequest) -> Option<(u64, String)> {
        let response = self
            .build_request(&self.client, request)
            .ok()?
            .header(reqwest::header::RANGE, "bytes=0-0")
            .send()
            .await
            .ok()?;
        if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
            return None;
        }
        let content_range = response
            .headers()
            .get(reqwest::header::CONTENT_RANGE)?
            .to_str()
            .ok()?;
        // Content-Range: bytes 0-0/12345
        let total = content_range.rsplit('/').next()?;
        let total = total.parse::<u64>().ok().filter(|size| *size > 0)?;
        Some((total, response.url().to_string()))
    }

    /// Download `request` to its destination.
    pub async fn download(
        &self,
        request: &DownloadRequest,
    ) -> Result<DownloadOutcome, DownloadError> {
        if self.is_cancelled() {
            return Err(DownloadError::Cancelled);
        }
        if let Some(parent) = request.destination.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| DownloadError::Other(e.to_string()))?;
        }

        match self.probe_range(request).await {
            Some((total, final_url)) if total >= SEGMENTATION_THRESHOLD_BYTES => {
                self.download_segmented(request, total, &final_url).await
            }
            _ => self.download_single(request).await,
        }
    }

    /// Single-stream fallback: no Range support (or no usable Content-Length).
    async fn download_single(
        &self,
        request: &DownloadRequest,
    ) -> Result<DownloadOutcome, DownloadError> {
        let response = self
            .build_request(&self.client, request)?
            .send()
            .await
            .map_err(|e| DownloadError::Other(e.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(DownloadError::HttpStatus(status.as_u16()));
        }
        let total = response.content_length();
        let part = partial_path(&request.destination);
        let mut file = tokio::fs::File::create(&part)
            .await
            .map_err(|e| DownloadError::Other(e.to_string()))?;
        let mut stream = response.bytes_stream();
        let received = AtomicU64::new(0);
        let last_notified = AtomicU64::new(0);
        while let Some(chunk) = stream.next().await {
            if self.is_cancelled() {
                drop(file);
                let _ = tokio::fs::remove_file(&part).await;
                return Err(DownloadError::Cancelled);
            }
            let chunk = chunk.map_err(|e| DownloadError::Other(e.to_string()))?;
            file.write_all(&chunk)
                .await
                .map_err(|e| DownloadError::Other(e.to_string()))?;
            received.fetch_add(chunk.len() as u64, Ordering::Relaxed);
            notify_progress(&received, &last_notified, &self.progress, total);
        }
        file.flush()
            .await
            .map_err(|e| DownloadError::Other(e.to_string()))?;
        drop(file);
        tokio::fs::rename(&part, &request.destination)
            .await
            .map_err(|e| DownloadError::Other(e.to_string()))?;
        let received = received.load(Ordering::Relaxed);
        if let Some(cb) = &self.progress {
            cb(received, total);
        }
        clear_partials(&request.destination);
        Ok(DownloadOutcome {
            path: request.destination.clone(),
            bytes: received,
            connections_used: 1,
            resumed: false,
        })
    }

    async fn download_segmented(
        &self,
        request: &DownloadRequest,
        total: u64,
        final_url: &str,
    ) -> Result<DownloadOutcome, DownloadError> {
        let by_size = ((total + MIN_SEGMENT_BYTES - 1) / MIN_SEGMENT_BYTES).max(1);
        let connections = by_size.min(request.connections.max(1) as u64).max(1) as usize;
        let segment_size = (total + connections as u64 - 1) / connections as u64;
        let starts: Vec<u64> = (0..connections).map(|i| i as u64 * segment_size).collect();
        let lengths: Vec<u64> = starts
            .iter()
            .map(|&start| std::cmp::min(start + segment_size, total) - start)
            .collect();

        let partial = partial_path(&request.destination);
        let progress_file = progress_path(&request.destination);
        let manifest_exists = tokio::fs::metadata(&progress_file).await.is_ok();
        let mut progress = if manifest_exists {
            read_segment_progress(&progress_file, &lengths)
                .await
                .unwrap_or_else(|| vec![0; connections])
        } else {
            vec![0; connections]
        };
        // A manifest without its data file is worthless: start those ranges over.
        if tokio::fs::metadata(&partial).await.is_err() {
            progress.fill(0);
        }
        let mut resumed = progress.iter().any(|&value| value > 0);

        let persist_lock = Arc::new(Mutex::new(()));
        if !manifest_exists {
            resumed |= migrate_legacy_parts(
                request,
                &partial,
                &progress_file,
                &starts,
                &lengths,
                &mut progress,
                &persist_lock,
            )
            .await?;
        }

        // One sparse file, pre-sized to the final length. Existing bytes are kept.
        let init = tokio::fs::OpenOptions::new()
            .create(true)
            .truncate(false) // keep already-downloaded ranges for resume
            .write(true)
            .open(&partial)
            .await
            .map_err(|e| DownloadError::Other(e.to_string()))?;
        init.set_len(total)
            .await
            .map_err(|e| DownloadError::Other(e.to_string()))?;
        drop(init);

        let received = Arc::new(AtomicU64::new(progress.iter().sum()));
        let last_notified = Arc::new(AtomicU64::new(0));
        let written: Arc<Vec<AtomicU64>> = Arc::new(
            progress
                .iter()
                .map(|&value| AtomicU64::new(value))
                .collect(),
        );
        let persisted: Arc<Vec<AtomicU64>> = Arc::new(
            progress
                .iter()
                .map(|&value| AtomicU64::new(value))
                .collect(),
        );
        notify_progress(&received, &last_notified, &self.progress, Some(total));

        let abort = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::with_capacity(connections);
        for index in 0..connections {
            let existing = progress[index];
            let segment_len = lengths[index];
            if existing >= segment_len {
                continue;
            }
            let range_start = starts[index] + existing;
            let range_end = starts[index] + segment_len - 1;
            // Use the post-redirect URL from the probe instead of the original
            // one: one resolve + 302 for the whole transfer, not one per segment.
            let url = final_url.to_string();
            let headers = request.headers.clone();
            let user_agent = request.user_agent.clone();
            let cancel = self.cancel.clone();
            let progress_cb = self.progress.clone();
            let counter = Arc::clone(&received);
            let notified = Arc::clone(&last_notified);
            let written = Arc::clone(&written);
            let persisted = Arc::clone(&persisted);
            let persist_lock = Arc::clone(&persist_lock);
            let progress_file = progress_file.clone();
            let partial = partial.clone();
            let abort = Arc::clone(&abort);
            let client = self.http1_client.clone();

            handles.push(tokio::spawn(async move {
                let mut builder = client.get(&url);
                if let Some(agent) = user_agent {
                    builder = builder.header(reqwest::header::USER_AGENT, agent);
                }
                for (key, value) in headers {
                    builder = builder.header(key, value);
                }
                let response = builder
                    .header(
                        reqwest::header::RANGE,
                        format!("bytes={}-{}", range_start, range_end),
                    )
                    .send()
                    .await
                    .map_err(|e| DownloadError::Other(e.to_string()))?;
                let status = response.status();
                if status != reqwest::StatusCode::PARTIAL_CONTENT {
                    return Err(DownloadError::HttpStatus(status.as_u16()));
                }

                let mut file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(&partial)
                    .await
                    .map_err(|e| DownloadError::Other(e.to_string()))?;
                file.seek(SeekFrom::Start(range_start))
                    .await
                    .map_err(|e| DownloadError::Other(e.to_string()))?;

                let mut stream = response.bytes_stream();
                while let Some(chunk) = stream.next().await {
                    if abort.load(Ordering::Relaxed) {
                        return Err(DownloadError::Cancelled);
                    }
                    if let Some(probe) = &cancel {
                        if probe() {
                            return Err(DownloadError::Cancelled);
                        }
                    }
                    let chunk = chunk.map_err(|e| DownloadError::Other(e.to_string()))?;
                    let n = chunk.len() as u64;
                    file.write_all(&chunk)
                        .await
                        .map_err(|e| DownloadError::Other(e.to_string()))?;
                    written[index].fetch_add(n, Ordering::Relaxed);
                    counter.fetch_add(n, Ordering::Relaxed);
                    notify_progress(&counter, &notified, &progress_cb, Some(total));

                    let current = written[index].load(Ordering::Relaxed);
                    let last = persisted[index].load(Ordering::Relaxed);
                    if current.saturating_sub(last) >= PROGRESS_PERSIST_BYTES
                        && persisted[index]
                            .compare_exchange(last, current, Ordering::Relaxed, Ordering::Relaxed)
                            .is_ok()
                    {
                        persist_segment_progress(&progress_file, &written, &persist_lock).await?;
                    }
                }
                file.flush()
                    .await
                    .map_err(|e| DownloadError::Other(e.to_string()))?;
                let current = written[index].load(Ordering::Relaxed);
                persisted[index].store(current, Ordering::Relaxed);
                persist_segment_progress(&progress_file, &written, &persist_lock).await?;
                Ok::<(), DownloadError>(())
            }));
        }

        // Wait for every segment even if one fails, otherwise the remaining
        // tasks would be detached and keep writing after we returned.
        let mut first_error = None;
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    abort.store(true, Ordering::Relaxed);
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
                Err(join_err) => {
                    abort.store(true, Ordering::Relaxed);
                    if first_error.is_none() {
                        first_error = Some(DownloadError::Other(format!(
                            "segment task failed: {}",
                            join_err
                        )));
                    }
                }
            }
        }
        if let Some(err) = first_error {
            return Err(err);
        }

        tokio::fs::rename(&partial, &request.destination)
            .await
            .map_err(|e| DownloadError::Other(e.to_string()))?;
        clear_partials(&request.destination);

        if let Some(cb) = &self.progress {
            cb(total, Some(total));
        }
        Ok(DownloadOutcome {
            path: request.destination.clone(),
            bytes: received.load(Ordering::Relaxed),
            connections_used: connections,
            resumed,
        })
    }
}

fn notify_progress(
    received: &AtomicU64,
    last_notified: &AtomicU64,
    progress: &Option<ProgressCallback>,
    total: Option<u64>,
) {
    let Some(cb) = progress else { return };
    let value = received.load(Ordering::Relaxed);
    let last = last_notified.load(Ordering::Relaxed);
    let crossed_threshold = value.saturating_sub(last) >= PROGRESS_NOTIFY_BYTES;
    let complete = total.map(|size| value >= size).unwrap_or(false);
    if (crossed_threshold || complete)
        && last_notified
            .compare_exchange(last, value, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        cb(value, total);
    }
}

async fn read_segment_progress(path: &Path, segment_lengths: &[u64]) -> Option<Vec<u64>> {
    let text = tokio::fs::read_to_string(path).await.ok()?;
    let lines: Vec<&str> = text.lines().collect();
    if lines.len() != segment_lengths.len() {
        return None;
    }
    let mut values = Vec::with_capacity(segment_lengths.len());
    for (line, limit) in lines.iter().zip(segment_lengths) {
        let value = line.trim().parse::<u64>().ok()?;
        values.push(value.min(*limit));
    }
    Some(values)
}

async fn persist_segment_progress(
    path: &Path,
    values: &[AtomicU64],
    lock: &Mutex<()>,
) -> Result<(), DownloadError> {
    let _guard = lock.lock().await;
    let temp = path.with_extension("progress.tmp");
    let mut text = String::with_capacity(values.len() * 16);
    for value in values {
        text.push_str(&value.load(Ordering::Relaxed).to_string());
        text.push('\n');
    }
    tokio::fs::write(&temp, text)
        .await
        .map_err(|e| DownloadError::Other(e.to_string()))?;
    tokio::fs::rename(&temp, path)
        .await
        .map_err(|e| DownloadError::Other(e.to_string()))?;
    Ok(())
}

/// Convert older `.partN` data files into the new single-file layout.
async fn migrate_legacy_parts(
    request: &DownloadRequest,
    partial: &Path,
    progress_file: &Path,
    starts: &[u64],
    lengths: &[u64],
    progress: &mut [u64],
    lock: &Mutex<()>,
) -> Result<bool, DownloadError> {
    // The old layout has no manifest, so any existing single `.part` is stale:
    // start from a zeroed file of the final size.
    let mut output = tokio::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(partial)
        .await
        .map_err(|e| DownloadError::Other(e.to_string()))?;
    let total: u64 = lengths.iter().sum();
    output
        .set_len(total)
        .await
        .map_err(|e| DownloadError::Other(e.to_string()))?;

    let mut migrated = false;
    for (index, &len) in lengths.iter().enumerate() {
        let legacy = legacy_segment_path(&request.destination, index);
        let existing = tokio::fs::metadata(&legacy)
            .await
            .ok()
            .map(|m| m.len())
            .unwrap_or(0)
            .min(len);
        if existing == 0 {
            continue;
        }
        output
            .seek(SeekFrom::Start(starts[index]))
            .await
            .map_err(|e| DownloadError::Other(e.to_string()))?;
        let input = tokio::fs::File::open(&legacy)
            .await
            .map_err(|e| DownloadError::Other(e.to_string()))?;
        let mut limited = input.take(existing);
        tokio::io::copy(&mut limited, &mut output)
            .await
            .map_err(|e| DownloadError::Other(e.to_string()))?;
        progress[index] = existing;
        migrated = true;
    }
    output
        .flush()
        .await
        .map_err(|e| DownloadError::Other(e.to_string()))?;
    drop(output);

    if migrated {
        let atomics: Vec<AtomicU64> = progress
            .iter()
            .map(|&value| AtomicU64::new(value))
            .collect();
        persist_segment_progress(progress_file, &atomics, lock).await?;
    }
    Ok(migrated)
}

fn file_name(destination: &Path) -> String {
    destination
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
        .unwrap_or_else(|| "download".to_string())
}

/// The single sparse file used by the segmented path.
fn partial_path(destination: &Path) -> PathBuf {
    destination.with_file_name(format!("{}.part", file_name(destination)))
}

fn progress_path(destination: &Path) -> PathBuf {
    destination.with_file_name(format!("{}.progress", file_name(destination)))
}

/// Legacy per-segment data file, still read once for migration.
fn legacy_segment_path(destination: &Path, index: usize) -> PathBuf {
    destination.with_file_name(format!("{}.part{}", file_name(destination), index))
}

/// Remove every partial file left by an interrupted or cancelled transfer of
/// `destination`. Call this when the host wants a clean re-download (e.g.
/// Nicasa's `force` flag) rather than a resume.
pub fn clear_partials(destination: &Path) {
    let name = file_name(destination);
    let legacy_prefix = format!("{}.part", name);
    let exact = [
        legacy_prefix.clone(),
        format!("{}.progress", name),
        format!("{}.progress.tmp", name),
    ];
    if let Some(dir) = destination.parent() {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let entry_name = entry.file_name().to_string_lossy().to_string();
                let is_exact = exact.iter().any(|candidate| candidate == &entry_name);
                let is_legacy_segment = entry_name.starts_with(&legacy_prefix)
                    && entry_name[legacy_prefix.len()..]
                        .chars()
                        .all(|c| c.is_ascii_digit());
                if is_exact || is_legacy_segment {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
    }
}
