//! Self-contained integration tests: a tiny range-aware HTTP server on localhost
//! exercises the real segmented path without any network dependency.

use std::io::{Read, Seek, SeekFrom, Write};
use std::net::TcpListener;
use std::sync::Arc;

use shared_download::{DownloadRequest, Downloader, MIN_SEGMENT_BYTES};

/// Spawn a one-shot HTTP server that serves `body`. When `range` is true it
/// honors `Range: bytes=S-E` with a 206 + Content-Range; otherwise it ignores
/// Range and always returns the full 200 body (forcing the single-stream path).
fn serve(body: Arc<Vec<u8>>, range: bool) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        // Serve a few requests: probe + one or more segments.
        for stream in listener.incoming().take(16) {
            let mut stream = match stream {
                Ok(s) => s,
                Err(_) => break,
            };
            let mut buf = [0u8; 2048];
            let n = stream.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
            let range_value = request.lines().find_map(|line| {
                let line = line.trim();
                let value = line.strip_prefix("range:")?.trim();
                let spec = value.strip_prefix("bytes=")?;
                let mut parts = spec.split('-');
                let start: u64 = parts.next()?.parse().ok()?;
                let end: u64 = parts.next()?.parse().ok()?;
                Some((start, end))
            });

            if range {
                if let Some((start, mut end)) = range_value {
                    end = end.min(body.len() as u64 - 1);
                    let chunk = &body[start as usize..=end as usize];
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        start,
                        end,
                        body.len(),
                        chunk.len()
                    );
                    stream.write_all(header.as_bytes()).unwrap();
                    stream.write_all(chunk).unwrap();
                    continue;
                }
            }
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(header.as_bytes()).unwrap();
            stream.write_all(&body).unwrap();
        }
    });
    format!("http://{}/file.bin", addr)
}

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "shared-download-test-{}-{}",
        tag,
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn segmented_download_reassembles_exact_bytes() {
    // Above the segmentation threshold so the engine actually splits.
    let body = Arc::new(
        (0..(5 * 1024 * 1024 + 123))
            .map(|i| (i % 251) as u8)
            .collect::<Vec<u8>>(),
    );
    let url = serve(body.clone(), true);
    let dir = temp_dir("segmented");
    let dest = dir.join("model.bin");

    let seen = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let seen_cb = seen.clone();
    let expected_len = body.len() as u64;
    let downloader = Downloader::new()
        .unwrap()
        .with_progress(Arc::new(move |received, total| {
            assert_eq!(total, Some(expected_len));
            seen_cb.store(received, std::sync::atomic::Ordering::SeqCst);
        }));

    let mut request = DownloadRequest::new(&url, &dest);
    request.connections = 8;
    let outcome = downloader.download(&request).await.unwrap();

    assert!(outcome.connections_used > 1, "expected segmentation");
    assert_eq!(std::fs::read(&dest).unwrap(), *body);
    assert_eq!(
        seen.load(std::sync::atomic::Ordering::SeqCst),
        body.len() as u64
    );
    assert_eq!(outcome.bytes, body.len() as u64);
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn server_without_range_falls_back_to_single_stream() {
    let body = Arc::new((0..(64 * 1024)).map(|i| (i % 7) as u8).collect::<Vec<u8>>());
    let url = serve(body.clone(), false);
    let dir = temp_dir("single");
    let dest = dir.join("file.bin");

    let downloader = Downloader::new().unwrap();
    let request = DownloadRequest::new(&url, &dest);
    let outcome = downloader.download(&request).await.unwrap();

    assert_eq!(outcome.connections_used, 1);
    assert_eq!(std::fs::read(&dest).unwrap(), *body);
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn existing_partial_segment_is_resumed() {
    // Seed a complete first segment so the engine skips it and flags resume.
    let body = Arc::new(vec![42u8; 5 * 1024 * 1024]);
    let url = serve(body.clone(), true);
    let dir = temp_dir("resume");
    let dest = dir.join("file.bin");

    let connections =
        ((body.len() as u64 + MIN_SEGMENT_BYTES - 1) / MIN_SEGMENT_BYTES).min(8) as usize;
    let segment_size = (body.len() + connections - 1) / connections;
    std::fs::write(
        dir.join("file.bin.part0"),
        vec![42u8; segment_size as usize],
    )
    .unwrap();

    let request = DownloadRequest::new(&url, &dest);
    let outcome = Downloader::new().unwrap().download(&request).await.unwrap();

    assert!(outcome.resumed, "engine should report a resumed segment");
    assert_eq!(std::fs::read(&dest).unwrap(), *body);
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn progress_manifest_resumes_into_single_part_file() {
    let body = Arc::new(
        (0..(5 * 1024 * 1024 + 123))
            .map(|i| (i % 251) as u8)
            .collect::<Vec<u8>>(),
    );
    let url = serve(body.clone(), true);
    let dir = temp_dir("manifest");
    let dest = dir.join("file.bin");

    // A 5 MB + 123 B body is clamped by MIN_SEGMENT_BYTES to 6 segments.
    let connections =
        ((body.len() as u64 + MIN_SEGMENT_BYTES - 1) / MIN_SEGMENT_BYTES).min(8) as usize;
    let segment_size = (body.len() + connections - 1) / connections;
    let partial = dir.join("file.bin.part");
    let mut file = std::fs::File::create(&partial).unwrap();
    file.write_all(&body[..segment_size]).unwrap();
    file.seek(SeekFrom::Start(body.len() as u64)).unwrap();
    file.write_all(&[0]).unwrap();
    drop(file);
    let mut manifest = format!("{}\n", segment_size);
    for _ in 1..connections {
        manifest.push_str("0\n");
    }
    std::fs::write(dir.join("file.bin.progress"), manifest).unwrap();

    let outcome = Downloader::new()
        .unwrap()
        .download(&DownloadRequest::new(&url, &dest))
        .await
        .unwrap();

    assert!(outcome.resumed, "manifest should mark a resumed segment");
    assert_eq!(outcome.connections_used, connections);
    assert_eq!(std::fs::read(&dest).unwrap(), *body);
    assert!(!dir.join("file.bin.part").exists());
    assert!(!dir.join("file.bin.progress").exists());
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn small_file_skips_segmentation() {
    let body = Arc::new(
        (0..(2 * 1024 * 1024 + 123))
            .map(|i| (i % 251) as u8)
            .collect::<Vec<u8>>(),
    );
    let url = serve(body.clone(), true);
    let dir = temp_dir("small");
    let dest = dir.join("file.bin");

    let mut request = DownloadRequest::new(&url, &dest);
    request.connections = 8;
    let outcome = Downloader::new().unwrap().download(&request).await.unwrap();

    assert_eq!(
        outcome.connections_used, 1,
        "small files should be single-stream"
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *body);
    std::fs::remove_dir_all(&dir).ok();
}
