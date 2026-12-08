//! Standalone benchmark helper for the shared downloader.
//!
//! Usage:
//!   cargo run --release --features tls-native --example bench_download -- \
//!       <url> <destination> <connections>
//!
//! The process proxy is passed explicitly because the library deliberately
//! does not enable reqwest's system-proxy feature; host apps own that policy.

use std::env;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use shared_download::{sha256_hex, DownloadRequest, Downloader};

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let mut args = env::args().skip(1);
    let url = args
        .next()
        .expect("usage: bench_download <url> <dest> <connections>");
    let destination = PathBuf::from(
        args.next()
            .expect("usage: bench_download <url> <dest> <connections>"),
    );
    let connections: usize = args
        .next()
        .expect("usage: bench_download <url> <dest> <connections>")
        .parse()
        .expect("connections must be a number");

    let proxy = env::var("HTTPS_PROXY")
        .or_else(|_| env::var("https_proxy"))
        .ok();
    let downloader = Downloader::with_proxy(proxy)
        .expect("failed to create downloader")
        .with_progress(Arc::new(move |received, total| {
            let percent = total.map(|t| received * 100 / t).unwrap_or(0);
            let slot = percent / 10;
            let last = LAST_PERCENT.load(Ordering::Relaxed);
            if slot > last
                && LAST_PERCENT
                    .compare_exchange(last, slot, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
            {
                println!("progress={}% bytes={}", slot * 10, received);
            }
        }));

    let mut request = DownloadRequest::new(url, &destination);
    request.connections = connections;
    request.user_agent = Some("shared-download-benchmark/0.1".to_string());

    let started = Instant::now();
    let outcome = downloader
        .download(&request)
        .await
        .expect("download failed");
    let elapsed = started.elapsed().as_secs_f64();

    let bytes = tokio::fs::metadata(&destination)
        .await
        .expect("missing destination")
        .len();
    let digest = sha256_hex(&destination).expect("failed to hash destination");

    println!("result=ok");
    println!("connections={}", outcome.connections_used);
    println!("resumed={}", outcome.resumed);
    println!("bytes={}", bytes);
    println!("seconds={:.3}", elapsed);
    println!("speed_mbps={:.2}", bytes as f64 / elapsed / 1_000_000.0);
    println!("sha256={}", digest);
}

static LAST_PERCENT: AtomicU64 = AtomicU64::new(0);
