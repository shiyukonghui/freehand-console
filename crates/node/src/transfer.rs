use crate::backend::sha256_file;
use fh_protocol::manifest::validate_digest;
use fh_protocol::secret::SecretString;
use futures_util::StreamExt;
use reqwest::header::{AUTHORIZATION, CONTENT_RANGE, RANGE};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::AsyncWriteExt;

const ARTIFACT_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DownloadErrorKind {
    Transient,
    Auth,
    Integrity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DownloadError {
    pub kind: DownloadErrorKind,
    pub message: String,
}

impl DownloadError {
    fn transient(message: impl Into<String>) -> Self {
        Self {
            kind: DownloadErrorKind::Transient,
            message: message.into(),
        }
    }
    fn auth(message: impl Into<String>) -> Self {
        Self {
            kind: DownloadErrorKind::Auth,
            message: message.into(),
        }
    }
    fn integrity(message: impl Into<String>) -> Self {
        Self {
            kind: DownloadErrorKind::Integrity,
            message: message.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DownloadOutcome {
    pub bytes: u64,
    pub resumed_from: u64,
    pub restarted: bool,
}

pub fn build_client() -> Result<reqwest::Client, String> {
    build_client_with_root(None)
}

/// Build the HTTPS client with normal certificate verification. An optional
/// DER root only adds a trusted anchor; it never disables verification.
pub fn build_client_with_root(extra_root_der: Option<&[u8]>) -> Result<reqwest::Client, String> {
    crate::install_crypto_provider();
    let mut builder = reqwest::Client::builder()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(15));
    if let Some(der) = extra_root_der {
        let certificate = reqwest::Certificate::from_der(der)
            .map_err(|error| format!("parse extra TLS root: {error}"))?;
        builder = builder.add_root_certificate(certificate);
    }
    builder.build().map_err(|error| {
        format!(
            "build HTTPS client: {error} (source={:?})",
            std::error::Error::source(&error)
        )
    })
}

fn validate_download_url(raw: &str) -> Result<(), DownloadError> {
    let url = url::Url::parse(raw).map_err(|_| DownloadError::auth("download URL is invalid"))?;
    if url.scheme() != "https" {
        return Err(DownloadError::auth("download URL must use https"));
    }
    if url.host_str().is_none() {
        return Err(DownloadError::auth("download URL has no host"));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(DownloadError::auth(
            "download URL must not contain credentials",
        ));
    }
    Ok(())
}

/// Download one artifact into its .part file, resuming with Range when bytes
/// are already present. A server returning 200 restarts from zero. The token
/// is only ever placed in the Authorization header of the same-origin request.
pub async fn fetch_artifact(
    client: &reqwest::Client,
    url: &str,
    token: &SecretString,
    part_path: &Path,
    expected_digest: &str,
    expected_size: u64,
) -> Result<DownloadOutcome, DownloadError> {
    fetch_artifact_with_progress(
        client,
        url,
        token,
        part_path,
        expected_digest,
        expected_size,
        |_| {},
    )
    .await
}

/// Same HTTPS/Range/digest verified download as `fetch_artifact`, invoking
/// `on_progress` with the current byte offset as chunks are written.
pub async fn fetch_artifact_with_progress<F: FnMut(u64)>(
    client: &reqwest::Client,
    url: &str,
    token: &SecretString,
    part_path: &Path,
    expected_digest: &str,
    expected_size: u64,
    mut on_progress: F,
) -> Result<DownloadOutcome, DownloadError> {
    validate_download_url(url)?;
    validate_digest(expected_digest)
        .map_err(|_| DownloadError::integrity("manifest digest is invalid"))?;
    if let Some(parent) = part_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|error| DownloadError::transient(format!("create staging dir: {error}")))?;
    }
    let mut offset = match tokio::fs::metadata(part_path).await {
        Ok(meta) => meta.len(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => {
            return Err(DownloadError::transient(format!(
                "stat partial download: {error}"
            )));
        }
    };
    if offset > expected_size {
        let _ = tokio::fs::remove_file(part_path).await;
        offset = 0;
    }
    if offset == expected_size {
        return verify_partial(part_path, expected_digest, expected_size, offset, false).await;
    }

    let mut request = client.get(url);
    if !token.is_empty() {
        request = request.header(AUTHORIZATION.as_str(), format!("Bearer {}", token.expose()));
    }
    if offset > 0 {
        request = request.header(RANGE.as_str(), format!("bytes={offset}-"));
    }
    let response = tokio::time::timeout(ARTIFACT_IDLE_TIMEOUT, request.send())
        .await
        .map_err(|_| DownloadError::transient("artifact request timed out"))?
        .map_err(|error| DownloadError::transient(format!("artifact request failed: {error}")))?;
    let status = response.status();
    let mut restarted = false;
    if status == reqwest::StatusCode::UNAUTHORIZED
        || status == reqwest::StatusCode::FORBIDDEN
        || status == reqwest::StatusCode::GONE
    {
        return Err(DownloadError::auth(format!(
            "download not authorized ({})",
            status.as_u16()
        )));
    }
    if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
        return verify_partial(part_path, expected_digest, expected_size, offset, false).await;
    }
    if status == reqwest::StatusCode::OK {
        offset = 0;
        restarted = true;
    } else if status == reqwest::StatusCode::PARTIAL_CONTENT {
        let range = response
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| DownloadError::transient("206 response has no Content-Range"))?;
        let (start, end, total) = parse_content_range(range)
            .ok_or_else(|| DownloadError::transient("206 Content-Range is malformed"))?;
        if start != offset {
            return Err(DownloadError::transient(
                "206 Content-Range start does not match offset",
            ));
        }
        if end < start || end >= total || total != expected_size {
            return Err(DownloadError::integrity(
                "Content-Range does not match manifest size",
            ));
        }
    } else if status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Err(DownloadError::transient(format!(
            "download endpoint returned {}",
            status.as_u16()
        )));
    } else {
        return Err(DownloadError::transient(format!(
            "download endpoint returned {}",
            status.as_u16()
        )));
    }

    let mut file = if restarted || offset == 0 {
        tokio::fs::File::create(part_path)
            .await
            .map_err(|error| DownloadError::transient(format!("create partial file: {error}")))?
    } else {
        let file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(part_path)
            .await
            .map_err(|error| DownloadError::transient(format!("open partial file: {error}")))?;
        file
    };
    let resumed_from = if restarted { 0 } else { offset };
    let mut written = offset;
    on_progress(written);
    let mut stream = response.bytes_stream();
    loop {
        let next_chunk = tokio::time::timeout(ARTIFACT_IDLE_TIMEOUT, stream.next())
            .await
            .map_err(|_| DownloadError::transient("artifact stream interrupted: idle timeout"))?;
        let Some(chunk) = next_chunk else {
            break;
        };
        let chunk = chunk.map_err(|error| {
            DownloadError::transient(format!("artifact stream interrupted: {error}"))
        })?;
        let next = written.saturating_add(chunk.len() as u64);
        if next > expected_size {
            drop(file);
            let _ = tokio::fs::remove_file(part_path).await;
            return Err(DownloadError::integrity("download exceeded manifest size"));
        }
        file.write_all(&chunk)
            .await
            .map_err(|error| DownloadError::transient(format!("write partial file: {error}")))?;
        written = next;
        on_progress(written);
    }
    file.flush()
        .await
        .map_err(|error| DownloadError::transient(format!("flush partial file: {error}")))?;
    file.sync_all()
        .await
        .map_err(|error| DownloadError::transient(format!("sync partial file: {error}")))?;
    drop(file);
    verify_partial(
        part_path,
        expected_digest,
        expected_size,
        written,
        restarted,
    )
    .await?;
    Ok(DownloadOutcome {
        bytes: written,
        resumed_from,
        restarted,
    })
}

async fn verify_partial(
    part_path: &Path,
    expected_digest: &str,
    expected_size: u64,
    written: u64,
    restarted: bool,
) -> Result<DownloadOutcome, DownloadError> {
    if written != expected_size {
        return Err(DownloadError::transient(format!(
            "download incomplete: {written} of {expected_size} bytes"
        )));
    }
    let path: PathBuf = part_path.to_path_buf();
    let verify = tokio::task::spawn_blocking(move || sha256_file(&path))
        .await
        .map_err(|_| DownloadError::transient("digest worker failed"))?
        .map_err(|error| DownloadError::transient(error))?;
    if verify.0 != expected_digest || verify.1 != expected_size {
        let _ = tokio::fs::remove_file(part_path).await;
        return Err(DownloadError::integrity(
            "downloaded artifact failed digest verification",
        ));
    }
    Ok(DownloadOutcome {
        bytes: written,
        resumed_from: if restarted { 0 } else { written },
        restarted,
    })
}

fn parse_content_range(value: &str) -> Option<(u64, u64, u64)> {
    let rest = value.strip_prefix("bytes ")?;
    let (span, total) = rest.split_once('/')?;
    let (start, end) = span.split_once('-')?;
    Some((start.parse().ok()?, end.parse().ok()?, total.parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_range_requires_absolute_byte_positions() {
        assert_eq!(parse_content_range("bytes 10-19/100"), Some((10, 19, 100)));
        assert_eq!(parse_content_range("bytes 10-19/*"), None);
        assert_eq!(parse_content_range("items 0-1/2"), None);
    }

    #[test]
    fn download_urls_must_be_https_without_embedded_credentials() {
        assert!(validate_download_url("https://download.example/a").is_ok());
        for bad in [
            "http://download.example/a",
            "file:///tmp/a",
            "https://u:p@download.example/a",
        ] {
            assert!(validate_download_url(bad).is_err(), "accepted {bad}");
        }
    }
}
