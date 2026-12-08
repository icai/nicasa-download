//! SHA-256 helpers shared by both hosts. Nicasa verifies its AI models this
//! way; Persim can use the same primitive for Metalink/checksum fields.

use std::path::Path;

use sha2::{Digest, Sha256};

/// Lowercase hex digest of a file's bytes.
pub fn sha256_hex(path: &Path) -> std::io::Result<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

/// Compare a file's digest against `expected`, case-insensitively.
pub fn verify_sha256(path: &Path, expected: &str) -> Result<(), String> {
    let actual = sha256_hex(path).map_err(|e| e.to_string())?;
    if !actual.eq_ignore_ascii_case(expected.trim()) {
        return Err(format!(
            "SHA-256 mismatch: expected {}, got {}",
            expected.trim(),
            actual
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digest_matches_known_value() {
        let dir = std::env::temp_dir().join(format!("shared-download-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("abc");
        std::fs::write(&file, b"abc").unwrap();
        // SHA-256("abc") is a well-known test vector.
        assert_eq!(
            sha256_hex(&file).unwrap(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert!(verify_sha256(
            &file,
            "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD"
        )
        .is_ok());
        assert!(verify_sha256(&file, "deadbeef").is_err());
        std::fs::remove_dir_all(&dir).ok();
    }
}
