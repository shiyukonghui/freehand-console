use crate::backend::sha256_file;
use crate::snapshot::UpdateSnapshot;
use crate::storage::{NodeLock, RuntimePaths, atomic_write_json, read_json};
use crate::transfer::{DownloadError, DownloadErrorKind, fetch_artifact_with_progress};
use fh_protocol::messages::{UpdateOffer, UpdateStatus};
use fh_protocol::secret::SecretString;
use fh_protocol::version::{SemVer, is_supported_target};
use serde::{Deserialize, Serialize};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub const MAX_UPDATE_PACKAGE_BYTES: u64 = 256 * 1024 * 1024;
pub const UPDATE_STATE_SCHEMA: u32 = 1;
pub const STATE_FILE: &str = "state.json";
pub const PLAN_FILE: &str = "plan.json";
pub const STARTED_FILE: &str = "started.json";
pub const FAILED_FILE: &str = "failed.json";

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn valid_artifact_id(value: &str) -> bool {
    valid_id(value) && value.starts_with("art_")
}

fn valid_digest(value: &str) -> bool {
    value.len() == 71
        && value.starts_with("sha256:")
        && value[7..]
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

pub fn validate_offer(
    offer: &UpdateOffer,
    now_ms: i64,
    current_version: &str,
    own_target: &str,
    suppressed_version: &str,
    suppressed_artifact_id: &str,
) -> Result<(), &'static str> {
    if !valid_id(&offer.offer_id) || !offer.offer_id.starts_with("up_") {
        return Err("bad_offer_id");
    }
    if !valid_artifact_id(&offer.artifact_id) {
        return Err("bad_artifact_id");
    }
    let wanted = SemVer::parse(&offer.version).map_err(|_| "invalid_version")?;
    let current = SemVer::parse(current_version).map_err(|_| "invalid_current_version")?;
    if !wanted.is_strictly_higher_than(&current) {
        return Err("version_not_higher");
    }
    if offer.target != own_target || !is_supported_target(&offer.target) {
        return Err("target_mismatch");
    }
    if offer.size == 0 || offer.size > MAX_UPDATE_PACKAGE_BYTES {
        return Err("size_limit_exceeded");
    }
    if offer.expires_at <= now_ms {
        return Err("offer_expired");
    }
    if !valid_digest(&offer.digest) {
        return Err("invalid_digest");
    }
    let parsed = url::Url::parse(&offer.url).map_err(|_| "invalid_url")?;
    if parsed.scheme() != "https"
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return Err("invalid_url");
    }
    if !suppressed_version.is_empty()
        && suppressed_version == offer.version
        && suppressed_artifact_id == offer.artifact_id
    {
        return Err("version_suppressed");
    }
    Ok(())
}

pub fn cross_platform_exe_suffix() -> &'static str {
    if cfg!(windows) { ".exe" } else { "" }
}

fn current_exe_extension() -> String {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.extension().and_then(|e| e.to_str()).map(str::to_owned))
        .unwrap_or_else(|| {
            cross_platform_exe_suffix()
                .trim_start_matches('.')
                .to_owned()
        })
}

pub fn staging_dir(paths: &RuntimePaths) -> PathBuf {
    paths.update_dir().join("staging")
}

pub fn package_path(paths: &RuntimePaths, artifact_id: &str) -> PathBuf {
    let ext = current_exe_extension();
    if ext.is_empty() {
        staging_dir(paths).join(format!("package-{artifact_id}"))
    } else {
        staging_dir(paths).join(format!("package-{artifact_id}.{ext}"))
    }
}

pub fn part_path(paths: &RuntimePaths, artifact_id: &str) -> PathBuf {
    let mut os = package_path(paths, artifact_id).into_os_string();
    os.push(".part");
    PathBuf::from(os)
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UpdateStateFile {
    pub schema: u32,
    pub target_version: String,
    pub offer_id: String,
    pub artifact_id: String,
    pub target: String,
    pub state: String,
    pub bytes_downloaded: u64,
    pub size_bytes: u64,
    pub reason: String,
    pub last_result: String,
    pub suppressed_version: String,
    pub suppressed_artifact_id: String,
    pub pending_failure: bool,
}

impl Default for UpdateStateFile {
    fn default() -> Self {
        Self {
            schema: UPDATE_STATE_SCHEMA,
            target_version: String::new(),
            offer_id: String::new(),
            artifact_id: String::new(),
            target: String::new(),
            state: "idle".to_owned(),
            bytes_downloaded: 0,
            size_bytes: 0,
            reason: String::new(),
            last_result: String::new(),
            suppressed_version: String::new(),
            suppressed_artifact_id: String::new(),
            pending_failure: false,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UpdatePlan {
    pub plan_id: String,
    pub parent_pid: u32,
    pub exe_path: String,
    pub staged_path: String,
    pub version: String,
    pub digest: String,
    pub args: Vec<String>,
    pub cwd: String,
    pub timeout_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StartedMarker {
    pub plan_id: String,
    pub version: String,
    pub pid: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FailedMarker {
    pub plan_id: String,
    pub version: String,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateExit {
    pub version: String,
    pub digest: String,
    pub staged_path: PathBuf,
}

pub struct UpdateStore {
    paths: RuntimePaths,
    pub state: UpdateStateFile,
}

impl UpdateStore {
    pub fn open(
        paths: &RuntimePaths,
        current_version: &str,
        now_ms: i64,
    ) -> Result<(Self, Option<UpdateStatus>), String> {
        let update_dir = paths.update_dir();
        fs::create_dir_all(staging_dir(paths))
            .map_err(|e| format!("create update staging dir: {e}"))?;
        fs::create_dir_all(update_dir.join("helper"))
            .map_err(|e| format!("create update helper dir: {e}"))?;
        let mut state: UpdateStateFile =
            read_json(&update_dir.join(STATE_FILE))?.unwrap_or_default();
        if state.schema != UPDATE_STATE_SCHEMA {
            state = UpdateStateFile::default();
        }
        let mut pending_failure = None;
        let failed_marker: Option<FailedMarker> = read_json(&update_dir.join(FAILED_FILE))?;
        if let Some(marker) = failed_marker {
            if state.target_version.is_empty() {
                state.target_version = marker.version.clone();
            }
            state.state = "failed".to_owned();
            state.reason = "apply_failed".to_owned();
            state.last_result = "failed".to_owned();
            state.suppressed_version = marker.version;
            state.suppressed_artifact_id = state.artifact_id.clone();
            state.pending_failure = true;
            let _ = fs::remove_file(update_dir.join(FAILED_FILE));
            let _ = fs::remove_file(update_dir.join(PLAN_FILE));
        }
        if !state.target_version.is_empty() && state.target_version == current_version {
            // The new process is now running the staged version. Keep the
            // target identity until the helper observes started.json: if the
            // new process fails before that marker, the helper rolls back and
            // the next old-version start reports apply_failed with the same
            // offer/version/artifact.
            state.state = "idle".to_owned();
            state.reason = "applied".to_owned();
            state.last_result = "applied".to_owned();
            state.bytes_downloaded = state.size_bytes;
            state.suppressed_version.clear();
            state.suppressed_artifact_id.clear();
            state.pending_failure = false;
            cleanup_after_applied(paths);
        } else if state.state == "restarting" {
            // A restart was committed but the process came back on the old
            // version without a helper marker: treat as apply failure.
            state = UpdateStateFile {
                schema: UPDATE_STATE_SCHEMA,
                target_version: state.target_version.clone(),
                offer_id: state.offer_id.clone(),
                artifact_id: state.artifact_id.clone(),
                target: state.target.clone(),
                state: "failed".to_owned(),
                bytes_downloaded: 0,
                size_bytes: state.size_bytes,
                reason: "apply_failed".to_owned(),
                last_result: "failed".to_owned(),
                suppressed_version: state.target_version.clone(),
                suppressed_artifact_id: state.artifact_id.clone(),
                pending_failure: true,
            };
            let _ = fs::remove_file(update_dir.join(PLAN_FILE));
            cleanup_staging_except(paths, None);
        } else if state.state == "failed" && state.reason == "auth_expired" {
            state.state = "idle".to_owned();
            state.reason = "auth_expired".to_owned();
            state.pending_failure = false;
        } else if state.state == "draining" {
            state.state = "staged".to_owned();
        } else if state.state == "failed"
            && state.reason == "apply_failed"
            && !state.pending_failure
        {
            state.pending_failure = true;
        } else if state.state == "idle" {
            state.pending_failure = false;
        }
        // Count actual partial bytes when resuming after a restart.
        if matches!(state.state.as_str(), "downloading" | "idle" | "failed")
            && !state.artifact_id.is_empty()
            && state.reason == "auth_expired"
        {
            if let Ok(meta) = fs::metadata(part_path(paths, &state.artifact_id)) {
                state.bytes_downloaded = meta.len().min(state.size_bytes);
            }
        }
        let keep_artifact = if matches!(state.state.as_str(), "downloading" | "staged")
            || (state.state == "idle" && state.reason == "auth_expired")
        {
            if state.artifact_id.is_empty() {
                None
            } else {
                Some(state.artifact_id.clone())
            }
        } else {
            None
        };
        cleanup_staging_except(paths, keep_artifact.as_deref());
        if state.pending_failure {
            pending_failure = Some(UpdateStatus {
                offer_id: state.offer_id.clone(),
                version: state.target_version.clone(),
                target: state.target.clone(),
                state: "failed".to_owned(),
                reason: state.reason.clone(),
                bytes_downloaded: 0,
            });
        }
        let store = Self {
            paths: paths.clone(),
            state,
        };
        store.save()?;
        let _ = now_ms;
        Ok((store, pending_failure))
    }

    pub fn save(&self) -> Result<(), String> {
        atomic_write_json(&self.paths.update_dir().join(STATE_FILE), &self.state)
    }

    pub fn snapshot(&self) -> UpdateSnapshot {
        UpdateSnapshot {
            available_version: self.state.target_version.clone(),
            state: self.state.state.clone(),
            bytes_downloaded: self.state.bytes_downloaded,
            size_bytes: self.state.size_bytes,
            reason: self.state.reason.clone(),
        }
    }

    pub fn accept_offer(&mut self, offer: &UpdateOffer, bytes: u64) -> Result<(), String> {
        if self.state.suppressed_version == offer.version {
            // Same version with a different artifact (delete + re-upload) is a
            // new release target; the old-artifact suppression no longer applies.
            self.state.suppressed_version.clear();
            self.state.suppressed_artifact_id.clear();
        } else if matches!(
            (SemVer::parse(&offer.version), SemVer::parse(&self.state.suppressed_version)),
            (Ok(new), Ok(old)) if new > old
        ) {
            self.state.suppressed_version.clear();
            self.state.suppressed_artifact_id.clear();
        }
        self.state.target_version = offer.version.clone();
        self.state.offer_id = offer.offer_id.clone();
        self.state.artifact_id = offer.artifact_id.clone();
        self.state.target = offer.target.clone();
        self.state.state = "downloading".to_owned();
        self.state.reason.clear();
        self.state.last_result.clear();
        self.state.pending_failure = false;
        self.state.bytes_downloaded = bytes;
        self.state.size_bytes = offer.size;
        self.save()
    }

    pub fn refresh_offer(&mut self, offer: &UpdateOffer) -> Result<(), String> {
        self.state.offer_id = offer.offer_id.clone();
        self.state.size_bytes = offer.size;
        self.state.bytes_downloaded = self.state.bytes_downloaded.min(offer.size);
        self.save()
    }

    pub fn set_progress(&mut self, bytes: u64) -> Result<(), String> {
        self.state.bytes_downloaded = bytes.min(self.state.size_bytes);
        self.save()
    }

    pub fn mark_staged(&mut self) -> Result<(), String> {
        self.state.state = "staged".to_owned();
        self.state.bytes_downloaded = self.state.size_bytes;
        self.state.reason.clear();
        self.save()
    }

    pub fn mark_draining(&mut self) -> Result<(), String> {
        self.state.state = "draining".to_owned();
        self.state.reason.clear();
        self.save()
    }

    pub fn revert_draining_to_staged(&mut self) -> Result<(), String> {
        if self.state.state == "draining" {
            self.state.state = "staged".to_owned();
            self.save()?;
        }
        Ok(())
    }

    pub fn mark_restarting(&mut self) -> Result<(), String> {
        self.state.state = "restarting".to_owned();
        self.state.reason.clear();
        self.save()
    }

    pub fn mark_auth_expired(&mut self) -> Result<(), String> {
        if let Ok(meta) = fs::metadata(part_path(&self.paths, &self.state.artifact_id)) {
            self.state.bytes_downloaded = meta.len().min(self.state.size_bytes);
        }
        self.state.state = "failed".to_owned();
        self.state.reason = "auth_expired".to_owned();
        self.state.last_result = "failed".to_owned();
        self.state.pending_failure = false;
        self.save()
    }

    pub fn mark_permanent_failure(&mut self, reason: &str) -> Result<(), String> {
        let artifact = self.state.artifact_id.clone();
        remove_artifact_files(&self.paths, &artifact);
        self.state.state = "failed".to_owned();
        self.state.reason = reason.to_owned();
        self.state.last_result = "failed".to_owned();
        self.state.bytes_downloaded = 0;
        self.state.suppressed_version = self.state.target_version.clone();
        self.state.suppressed_artifact_id = artifact;
        self.state.pending_failure = false;
        self.save()
    }

    pub fn send_pending_failure(&mut self) -> Result<(), String> {
        self.state.pending_failure = false;
        self.save()
    }

    pub fn clear_for_withdraw(&mut self, reason: &str) -> Result<(), String> {
        let artifact = self.state.artifact_id.clone();
        let cleared_version = self.state.target_version.clone();
        remove_artifact_files(&self.paths, &artifact);
        if reason == "version_deleted"
            && self.state.suppressed_version == cleared_version
            && (self.state.suppressed_artifact_id.is_empty()
                || self.state.suppressed_artifact_id == artifact)
        {
            self.state.suppressed_version.clear();
            self.state.suppressed_artifact_id.clear();
        } else if reason == "version_deleted" && !cleared_version.is_empty() {
            // Even when a suppressed version is withdrawn, deletion clears
            // suppression so a later re-upload is treated as a new release.
            if self.state.suppressed_version == cleared_version {
                self.state.suppressed_version.clear();
                self.state.suppressed_artifact_id.clear();
            }
        }
        self.state.target_version.clear();
        self.state.offer_id.clear();
        self.state.artifact_id.clear();
        self.state.target.clear();
        self.state.state = "idle".to_owned();
        self.state.bytes_downloaded = 0;
        self.state.size_bytes = 0;
        self.state.reason = reason.to_owned();
        self.state.last_result = "withdrawn".to_owned();
        self.state.pending_failure = false;
        self.save()
    }

    pub fn clear_suppressed_for(&mut self, artifact_id: &str) -> Result<(), String> {
        if !artifact_id.is_empty() && self.state.suppressed_artifact_id == artifact_id {
            self.state.suppressed_version.clear();
            self.state.suppressed_artifact_id.clear();
            self.save()?;
        }
        Ok(())
    }

    pub fn paths(&self) -> &RuntimePaths {
        &self.paths
    }
}

fn cleanup_after_applied(paths: &RuntimePaths) {
    cleanup_staging_except(paths, None);
    let update_dir = paths.update_dir();
    let _ = fs::remove_file(update_dir.join(FAILED_FILE));
    // plan.json must survive until the helper observes started.json; it is
    // removed by the helper on success (or after writing failed.json on
    // rollback).
    let current_plan: Option<UpdatePlan> = read_json(&update_dir.join(PLAN_FILE)).ok().flatten();
    let skip_plan = current_plan.as_ref().map(|p| p.plan_id.as_str());
    if let Ok(exe) = std::env::current_exe() {
        let exe = fs::canonicalize(&exe).unwrap_or(exe);
        cleanup_executable_leftovers(&exe, skip_plan);
    }
}

fn remove_artifact_files(paths: &RuntimePaths, artifact_id: &str) {
    if artifact_id.is_empty() {
        return;
    }
    let _ = fs::remove_file(package_path(paths, artifact_id));
    let _ = fs::remove_file(part_path(paths, artifact_id));
}

fn cleanup_staging_except(paths: &RuntimePaths, keep_artifact: Option<&str>) {
    let dir = staging_dir(paths);
    let keep_pkg = keep_artifact.map(|a| package_path(paths, a));
    let keep_part = keep_artifact.map(|a| part_path(paths, a));
    if let Ok(entries) = fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if keep_pkg.as_ref() == Some(&path) || keep_part.as_ref() == Some(&path) {
                continue;
            }
            if path.is_file() {
                let _ = fs::remove_file(path);
            }
        }
    }
}

/// Stale backup/temp files beside the executable are cleaned only after a
/// successful startup on the staged version.
pub fn cleanup_executable_leftovers(exe: &Path, skip_plan_id: Option<&str>) {
    let Some(parent) = exe.parent() else { return };
    let Some(name) = exe.file_name().and_then(|v| v.to_str()) else {
        return;
    };
    if let Ok(entries) = fs::read_dir(parent) {
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(file_name) = path.file_name().and_then(|v| v.to_str()) else {
                continue;
            };
            let backup_prefix = format!("{name}.fh-backup-");
            let new_prefix = format!("{name}.fh-new-");
            if let Some(plan_id) = skip_plan_id {
                if file_name == format!("{backup_prefix}{plan_id}")
                    || file_name == format!("{new_prefix}{plan_id}")
                {
                    continue;
                }
            }
            if file_name.starts_with(&backup_prefix) || file_name.starts_with(&new_prefix) {
                let _ = fs::remove_file(path);
            }
        }
    }
}

#[derive(Debug)]
pub enum UpdateWorkerError {
    Transient(String),
    AuthExpired,
    Permanent(&'static str),
}

impl From<DownloadError> for UpdateWorkerError {
    fn from(error: DownloadError) -> Self {
        match error.kind {
            DownloadErrorKind::Transient => Self::Transient(error.message),
            DownloadErrorKind::Auth => Self::AuthExpired,
            DownloadErrorKind::Integrity => Self::Permanent("integrity_mismatch"),
        }
    }
}

/// Download (resuming .part via Range) into staging and verify size+SHA-256.
pub async fn download_update_package<F: FnMut(u64)>(
    client: &reqwest::Client,
    paths: &RuntimePaths,
    offer: &UpdateOffer,
    mut on_progress: F,
) -> Result<PathBuf, UpdateWorkerError> {
    let part = part_path(paths, &offer.artifact_id);
    let final_path = package_path(paths, &offer.artifact_id);
    if final_path.is_file() {
        let meta = tokio::fs::metadata(&final_path).await;
        if let Ok(meta) = meta
            && meta.len() == offer.size
        {
            let path_for_hash = final_path.clone();
            let digest = offer.digest.clone();
            let size = offer.size;
            let verified = tokio::task::spawn_blocking(move || {
                sha256_file(&path_for_hash)
                    .map(|(d, n)| d == digest && n == size)
                    .unwrap_or(false)
            })
            .await
            .unwrap_or(false);
            if verified {
                on_progress(offer.size);
                return Ok(final_path);
            }
            let _ = tokio::fs::remove_file(&final_path).await;
        }
    }
    if let Some(parent) = part.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|_e| UpdateWorkerError::Permanent("staging_failed"))?;
    }
    let token = SecretString::new(offer.token.clone());
    let outcome = fetch_artifact_with_progress(
        client,
        &offer.url,
        &token,
        &part,
        &offer.digest,
        offer.size,
        |bytes| on_progress(bytes),
    )
    .await?;
    debug_assert_eq!(outcome.bytes, offer.size);
    if final_path.exists() {
        tokio::fs::remove_file(&final_path)
            .await
            .map_err(|_| UpdateWorkerError::Permanent("staging_failed"))?;
    }
    tokio::fs::rename(&part, &final_path)
        .await
        .map_err(|_| UpdateWorkerError::Permanent("staging_failed"))?;
    on_progress(offer.size);
    Ok(final_path)
}

struct TempCleanup(PathBuf);
impl Drop for TempCleanup {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// Preflight in the original executable directory: writable check, copy to a
/// temporary sibling, mark executable on Unix, run `--version` and require the
/// offered version. The temporary file is always deleted.
pub fn precheck_update_package(
    current_exe: &Path,
    staged_path: &Path,
    version: &str,
) -> Result<(), UpdateWorkerError> {
    let parent = current_exe
        .parent()
        .ok_or(UpdateWorkerError::Permanent("install_dir_not_writable"))?;
    let file_name = current_exe
        .file_name()
        .and_then(|v| v.to_str())
        .ok_or(UpdateWorkerError::Permanent("install_dir_not_writable"))?;
    let mut nonce = [0u8; 8];
    getrandom::fill(&mut nonce).map_err(|_| UpdateWorkerError::Permanent("precheck_failed"))?;
    let temp = parent.join(format!(".{file_name}.update-check-{}", hex::encode(nonce)));
    // Probe directory writability before any potentially expensive copy.
    {
        let mut probe = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temp)
            .map_err(|_| UpdateWorkerError::Permanent("install_dir_not_writable"))?;
        let _ = probe.write_all(b"");
    }
    let _cleanup = TempCleanup(temp.clone());
    fs::copy(staged_path, &temp)
        .map_err(|_| UpdateWorkerError::Permanent("install_dir_not_writable"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = fs::metadata(&temp)
            .map_err(|_| UpdateWorkerError::Permanent("install_dir_not_writable"))?
            .permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&temp, perms)
            .map_err(|_| UpdateWorkerError::Permanent("install_dir_not_writable"))?;
    }
    let output = Command::new(&temp)
        .arg("--version")
        .output()
        .map_err(|_| UpdateWorkerError::Permanent("precheck_failed"))?;
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    text.push('\n');
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    if !output.status.success() || !text.contains(version) {
        return Err(UpdateWorkerError::Permanent("version_mismatch"));
    }
    Ok(())
}

/// Verify an existing staged package and rerun preflight, used when a valid
/// new offer arrives for a file staged in an earlier connection.
pub fn verify_and_precheck_staged(
    current_exe: &Path,
    staged_path: &Path,
    digest: &str,
    size: u64,
    version: &str,
) -> Result<(), UpdateWorkerError> {
    let (actual_digest, actual_size) =
        sha256_file(staged_path).map_err(|_| UpdateWorkerError::Permanent("integrity_mismatch"))?;
    if actual_digest != digest || actual_size != size {
        return Err(UpdateWorkerError::Permanent("integrity_mismatch"));
    }
    precheck_update_package(current_exe, staged_path, version)
}

#[cfg(windows)]
fn process_alive(pid: u32) -> bool {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn OpenProcess(
            desired_access: u32,
            inherit_handle: i32,
            process_id: u32,
        ) -> *mut core::ffi::c_void;
        fn WaitForSingleObject(handle: *mut core::ffi::c_void, milliseconds: u32) -> u32;
        fn CloseHandle(handle: *mut core::ffi::c_void) -> i32;
    }
    const SYNCHRONIZE: u32 = 0x0010_0000;
    const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
    const WAIT_TIMEOUT: u32 = 258;
    unsafe {
        let handle = OpenProcess(SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if handle.is_null() {
            return false;
        }
        let waited = WaitForSingleObject(handle, 0);
        CloseHandle(handle);
        waited == WAIT_TIMEOUT
    }
}

#[cfg(target_os = "linux")]
fn process_alive(pid: u32) -> bool {
    std::path::Path::new("/proc").join(pid.to_string()).exists()
}

#[cfg(not(any(windows, target_os = "linux")))]
fn process_alive(pid: u32) -> bool {
    std::path::Path::new("/proc").join(pid.to_string()).exists()
}

fn wait_for_parent_exit(pid: u32, timeout: Duration) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    if pid == 0 || pid == std::process::id() {
        return Ok(());
    }
    while process_alive(pid) {
        if Instant::now() >= deadline {
            return Err(format!("parent process {pid} did not exit before timeout"));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(())
}

fn wait_for_runtime_lock(paths: &RuntimePaths, timeout: Duration) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    loop {
        match NodeLock::acquire(paths) {
            Ok(lock) => {
                drop(lock);
                return Ok(());
            }
            Err(error) => {
                if Instant::now() >= deadline {
                    return Err(format!("runtime lock was not released: {error}"));
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

fn process_still_running(child: &mut Child) -> Result<bool, String> {
    match child.try_wait() {
        Ok(None) => Ok(true),
        Ok(Some(_)) => Ok(false),
        Err(error) => Err(format!("wait for update child: {error}")),
    }
}

fn spawn_with_plan(exe: &Path, plan: &UpdatePlan) -> Result<Child, String> {
    let mut command = Command::new(exe);
    command.args(&plan.args).current_dir(&plan.cwd);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // Keep the relaunched node in its own process group.
        command.creation_flags(0x00000200);
    }
    command
        .spawn()
        .map_err(|error| format!("spawn {}: {error}", exe.display()))
}

fn write_marker(path: &Path, marker: &impl Serialize) {
    let _ = atomic_write_json(path, marker);
}

fn helper_error_log(plan_path: &Path, message: &str) {
    eprintln!("update-helper: {message}");
    if let Some(parent) = plan_path.parent() {
        let log = parent.join("helper.log");
        if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(log) {
            let _ = writeln!(file, "{message}");
        }
    }
}

/// Hidden helper entry point. Replaces the original executable only after the
/// old process released its runtime lock, asks the new process to write
/// started.json, and rolls back to the old executable on startup failure.
pub fn run_update_helper(plan_path: &Path) -> Result<(), String> {
    let plan: UpdatePlan = read_json(plan_path)?
        .ok_or_else(|| format!("update plan missing: {}", plan_path.display()))?;
    let update_dir = plan_path
        .parent()
        .ok_or_else(|| "update plan has no parent directory".to_owned())?;
    let runtime_root = update_dir
        .parent()
        .ok_or_else(|| "update directory has no runtime root".to_owned())?;
    let paths = RuntimePaths::new(runtime_root);
    let exe = PathBuf::from(&plan.exe_path);
    let staged = PathBuf::from(&plan.staged_path);
    let backup = {
        let mut os = exe.as_os_str().to_os_string();
        os.push(format!(".fh-backup-{}", plan.plan_id));
        PathBuf::from(os)
    };
    let new_temp = {
        let mut os = exe.as_os_str().to_os_string();
        os.push(format!(".fh-new-{}", plan.plan_id));
        PathBuf::from(os)
    };
    let started_path = update_dir.join(STARTED_FILE);
    let failed_path = update_dir.join(FAILED_FILE);
    let plan_file = update_dir.join(PLAN_FILE);
    let cleanup_temp = || {
        let _ = fs::remove_file(&new_temp);
    };

    if let Err(error) = wait_for_parent_exit(plan.parent_pid, Duration::from_secs(60)) {
        helper_error_log(plan_path, &error);
        return Err(error);
    }
    if let Err(error) = wait_for_runtime_lock(&paths, Duration::from_secs(60)) {
        helper_error_log(plan_path, &error);
        return Err(error);
    }
    if !exe.is_file() || !staged.is_file() {
        let message = "original executable or staged package is missing";
        helper_error_log(plan_path, message);
        write_marker(
            &failed_path,
            &FailedMarker {
                plan_id: plan.plan_id.clone(),
                version: plan.version.clone(),
                reason: "apply_failed".to_owned(),
            },
        );
        return Err(message.to_owned());
    }

    let launch_old = || -> Result<Child, String> { spawn_with_plan(&exe, &plan) };
    let fail_and_rollback =
        |plan_path: &Path, new_child: Option<&mut Child>, reason: &str| -> Result<(), String> {
            if let Some(child) = new_child {
                let _ = child.kill();
                let _ = child.wait();
            }
            cleanup_temp();
            if backup.is_file() {
                let _ = fs::remove_file(&exe);
                if let Err(error) = fs::rename(&backup, &exe) {
                    helper_error_log(plan_path, &format!("restore backup failed: {error}"));
                }
            }
            write_marker(
                &failed_path,
                &FailedMarker {
                    plan_id: plan.plan_id.clone(),
                    version: plan.version.clone(),
                    reason: reason.to_owned(),
                },
            );
            let _ = fs::remove_file(&plan_file);
            let _ = fs::remove_file(&started_path);
            let _ = fs::remove_file(&staged);
            let relaunch = launch_old();
            if let Err(error) = relaunch {
                helper_error_log(
                    plan_path,
                    &format!("relaunch old executable failed: {error}"),
                );
            }
            helper_error_log(
                plan_path,
                &format!("update failed ({reason}); rolled back to old executable"),
            );
            Err(reason.to_owned())
        };

    // 1) Move the old executable aside. If this fails the original is intact.
    if let Err(error) = fs::rename(&exe, &backup) {
        let message = format!("backup original executable failed: {error}");
        helper_error_log(plan_path, &message);
        write_marker(
            &failed_path,
            &FailedMarker {
                plan_id: plan.plan_id.clone(),
                version: plan.version.clone(),
                reason: "apply_failed".to_owned(),
            },
        );
        let _ = fs::remove_file(&plan_file);
        let _ = fs::remove_file(&staged);
        let _ = launch_old();
        return Err(message);
    }
    // 2) Install new executable through a same-directory temp + rename.
    let install = (|| -> Result<(), String> {
        let mut input = fs::File::open(&staged).map_err(|e| format!("open staged: {e}"))?;
        let mut output = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&new_temp)
            .map_err(|e| format!("create new executable temp: {e}"))?;
        std::io::copy(&mut input, &mut output).map_err(|e| format!("copy new executable: {e}"))?;
        output
            .sync_all()
            .map_err(|e| format!("sync new executable: {e}"))?;
        drop(output);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = fs::metadata(&new_temp)
                .map_err(|e| format!("stat new executable: {e}"))?
                .permissions();
            perms.set_mode(0o755);
            fs::set_permissions(&new_temp, perms)
                .map_err(|e| format!("chmod new executable: {e}"))?;
        }
        fs::rename(&new_temp, &exe).map_err(|e| format!("install new executable: {e}"))?;
        Ok(())
    })();
    if let Err(error) = install {
        helper_error_log(plan_path, &error);
        return fail_and_rollback(plan_path, None, "apply_failed");
    }
    cleanup_temp();

    // 3) Start the replacement and wait for its started.json marker.
    // Remove any stale marker BEFORE spawning so the new process cannot race
    // with cleanup of its own freshly written marker.
    let _ = fs::remove_file(&started_path);
    let mut child = match spawn_with_plan(&exe, &plan) {
        Ok(child) => child,
        Err(error) => {
            helper_error_log(plan_path, &error);
            return fail_and_rollback(plan_path, None, "apply_failed");
        }
    };
    let deadline = Instant::now() + Duration::from_millis(plan.timeout_ms.max(1_000));
    loop {
        if started_path.is_file() {
            match read_json::<StartedMarker>(&started_path) {
                Ok(Some(marker)) if marker.plan_id == plan.plan_id => {
                    if marker.version == plan.version && marker.pid == child.id() {
                        match process_still_running(&mut child) {
                            Ok(true) => break,
                            Ok(false) => {
                                return fail_and_rollback(
                                    plan_path,
                                    Some(&mut child),
                                    "apply_failed",
                                );
                            }
                            Err(error) => {
                                helper_error_log(plan_path, &error);
                                return fail_and_rollback(
                                    plan_path,
                                    Some(&mut child),
                                    "apply_failed",
                                );
                            }
                        }
                    } else {
                        helper_error_log(
                            plan_path,
                            "started marker does not match plan version/pid",
                        );
                        return fail_and_rollback(plan_path, Some(&mut child), "apply_failed");
                    }
                }
                Ok(Some(_)) | Ok(None) | Err(_) => {
                    // Another/stale marker: ignore until ours arrives or timeout.
                }
            }
        }
        match process_still_running(&mut child) {
            Ok(false) => {
                helper_error_log(
                    plan_path,
                    "new process exited before writing started marker",
                );
                return fail_and_rollback(plan_path, Some(&mut child), "apply_failed");
            }
            Err(error) => {
                helper_error_log(plan_path, &error);
                return fail_and_rollback(plan_path, Some(&mut child), "apply_failed");
            }
            Ok(true) => {}
        }
        if Instant::now() >= deadline {
            helper_error_log(
                plan_path,
                "new process did not write started marker before timeout",
            );
            return fail_and_rollback(plan_path, Some(&mut child), "apply_failed");
        }
        std::thread::sleep(Duration::from_millis(100));
    }

    // 4) Success: detach from child, clean backup/staging/plan.
    drop(child);
    let _ = fs::remove_file(&backup);
    let _ = fs::remove_file(&staged);
    let mut part_os = staged.into_os_string();
    part_os.push(".part");
    let _ = fs::remove_file(PathBuf::from(part_os));
    let _ = fs::remove_file(&started_path);
    let _ = fs::remove_file(&plan_file);
    helper_error_log(plan_path, "update applied successfully");
    Ok(())
}

/// Called by the relaunched node after it acquired the runtime lock and
/// loaded connection/trust material. Writes started.json only when a pending
/// plan matches the running binary version.
pub fn write_started_marker(paths: &RuntimePaths, current_version: &str) -> Result<bool, String> {
    let update_dir = paths.update_dir();
    let Some(plan): Option<UpdatePlan> = read_json(&update_dir.join(PLAN_FILE))? else {
        return Ok(false);
    };
    if plan.version != current_version {
        return Ok(false);
    }
    let marker = StartedMarker {
        plan_id: plan.plan_id,
        version: current_version.to_owned(),
        pid: std::process::id(),
    };
    atomic_write_json(&update_dir.join(STARTED_FILE), &marker)?;
    Ok(true)
}

/// CLI handoff: copy the current executable to update/helper, write a
/// secret-free plan.json, spawn the detached helper, and return once it was
/// launched. The caller then exits with the update restart exit code.
pub fn launch_update_helper(
    paths: &RuntimePaths,
    exit: &UpdateExit,
    args: Vec<String>,
    helper_timeout_ms: u64,
) -> Result<(), String> {
    let update_dir = paths.update_dir();
    let helper_dir = update_dir.join("helper");
    fs::create_dir_all(&helper_dir).map_err(|e| format!("create helper dir: {e}"))?;
    let current_exe =
        std::env::current_exe().map_err(|e| format!("locate current executable: {e}"))?;
    let exe = fs::canonicalize(&current_exe).unwrap_or(current_exe);
    let cwd = std::env::current_dir()
        .map(|p| fs::canonicalize(&p).unwrap_or(p))
        .map_err(|e| format!("locate working directory: {e}"))?;
    let ext = exe
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| format!(".{e}"))
        .unwrap_or_else(|| cross_platform_exe_suffix().to_owned());
    let helper_exe = helper_dir.join(format!("fh-console-helper{ext}"));
    let helper_temp = helper_dir.join(format!("fh-console-helper{ext}.new"));
    fs::copy(&exe, &helper_temp).map_err(|e| format!("copy helper executable: {e}"))?;
    if helper_exe.exists() {
        let _ = fs::remove_file(&helper_exe);
    }
    fs::rename(&helper_temp, &helper_exe).map_err(|e| format!("install helper executable: {e}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = fs::metadata(&helper_exe) {
            let mut perms = meta.permissions();
            perms.set_mode(0o755);
            let _ = fs::set_permissions(&helper_exe, perms);
        }
    }
    let mut nonce = [0u8; 12];
    getrandom::fill(&mut nonce).map_err(|e| format!("generate plan id: {e}"))?;
    let plan_id = format!("upd_{}", hex::encode(nonce));
    let plan = UpdatePlan {
        plan_id,
        parent_pid: std::process::id(),
        exe_path: exe.to_string_lossy().into_owned(),
        staged_path: exit.staged_path.to_string_lossy().into_owned(),
        version: exit.version.clone(),
        digest: exit.digest.clone(),
        args,
        cwd: cwd.to_string_lossy().into_owned(),
        timeout_ms: helper_timeout_ms,
    };
    let plan_path = update_dir.join(PLAN_FILE);
    let _ = fs::remove_file(update_dir.join(STARTED_FILE));
    let _ = fs::remove_file(update_dir.join(FAILED_FILE));
    atomic_write_json(&plan_path, &plan)?;
    let log_path = update_dir.join("helper.log");
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .map_err(|e| format!("open helper log: {e}"))?;
    let log_err = log
        .try_clone()
        .map_err(|e| format!("clone helper log: {e}"))?;
    let mut command = Command::new(&helper_exe);
    command
        .arg("__apply-update")
        .arg(&plan_path)
        .current_dir(paths.root())
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log_err));
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP: survive parent exit and
        // avoid sharing the foreground console.
        command.creation_flags(0x00000008 | 0x00000200);
    }
    match command.spawn() {
        Ok(_) => Ok(()),
        Err(error) => {
            let marker = FailedMarker {
                plan_id: plan.plan_id.clone(),
                version: plan.version.clone(),
                reason: "apply_failed".to_owned(),
            };
            let _ = atomic_write_json(&update_dir.join(FAILED_FILE), &marker);
            let _ = fs::remove_file(&plan_path);
            Err(format!("spawn update helper: {error}"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fh_protocol::sign::{control_signing_domain, sign_bytes};
    use serde_json::json;

    fn offer(version: &str, target: &str) -> UpdateOffer {
        UpdateOffer {
            offer_id: "up_0123456789abcdef01234567".into(),
            version: version.into(),
            target: target.into(),
            artifact_id: "art_0123456789abcdef01234567".into(),
            url: "https://example.test/api/v1/communicator-artifacts/art_0123456789abcdef01234567"
                .into(),
            token: "tok".into(),
            digest: format!("sha256:{}", "a".repeat(64)),
            size: 123,
            expires_at: 10_000,
            sig: "sig".into(),
        }
    }

    #[test]
    fn offer_validation_rejects_tamper_expiry_target_and_non_higher_version() {
        let now = 1_000;
        assert!(
            validate_offer(
                &offer("0.2.0", "windows-x86_64"),
                now,
                "0.1.0",
                "windows-x86_64",
                "",
                ""
            )
            .is_ok()
        );
        assert_eq!(
            validate_offer(
                &offer("0.1.0", "windows-x86_64"),
                now,
                "0.1.0",
                "windows-x86_64",
                "",
                ""
            ),
            Err("version_not_higher")
        );
        assert_eq!(
            validate_offer(
                &offer("0.2.0", "linux-x86_64"),
                now,
                "0.1.0",
                "windows-x86_64",
                "",
                ""
            ),
            Err("target_mismatch")
        );
        let mut expired = offer("0.2.0", "windows-x86_64");
        expired.expires_at = now;
        assert_eq!(
            validate_offer(&expired, now, "0.1.0", "windows-x86_64", "", ""),
            Err("offer_expired")
        );
        let mut http = offer("0.2.0", "windows-x86_64");
        http.url = "http://example.test/a".into();
        assert_eq!(
            validate_offer(&http, now, "0.1.0", "windows-x86_64", "", ""),
            Err("invalid_url")
        );
        let mut bad_digest = offer("0.2.0", "windows-x86_64");
        bad_digest.digest = "sha256:xyz".into();
        assert_eq!(
            validate_offer(&bad_digest, now, "0.1.0", "windows-x86_64", "", ""),
            Err("invalid_digest")
        );
        assert_eq!(
            validate_offer(
                &offer("0.2.0", "windows-x86_64"),
                now,
                "0.1.0",
                "windows-x86_64",
                "0.2.0",
                "art_0123456789abcdef01234567"
            ),
            Err("version_suppressed")
        );
    }

    #[test]
    fn signed_offer_domain_verifies_with_control_signature_helper() {
        let seed = hex::encode([9u8; 32]);
        let mut unsigned = json!({
            "offer_id": "up_0123456789abcdef01234567", "version": "0.2.0",
            "target": "windows-x86_64", "artifact_id": "art_0123456789abcdef01234567",
            "url": "https://example.test/comm", "token": "secret-download-token",
            "digest": format!("sha256:{}", "b".repeat(64)), "size": 123, "expires_at": 1760000000000i64
        });
        let domain = control_signing_domain("update.offer", "m_1", 5000, &unsigned).unwrap();
        let sig = sign_bytes(&seed, domain.as_bytes()).unwrap();
        unsigned["sig"] = json!(sig);
        let pubkey = fh_protocol::sign::signing_public_key_hex(&seed).unwrap();
        fh_protocol::sign::verify_control_signature(
            "update.offer",
            "m_1",
            5000,
            &unsigned,
            &pubkey,
        )
        .unwrap();
        unsigned["token"] = json!("tampered");
        assert!(
            fh_protocol::sign::verify_control_signature(
                "update.offer",
                "m_1",
                5000,
                &unsigned,
                &pubkey
            )
            .is_err()
        );
    }

    #[test]
    fn applied_then_rollback_failed_marker_keeps_offer_and_artifact_for_apply_failed() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut state = UpdateStateFile::default();
        state.target_version = "0.2.0".into();
        state.offer_id = "up_1".into();
        state.target = "windows-x86_64".into();
        state.artifact_id = "art_1".into();
        state.state = "restarting".into();
        state.size_bytes = 10;
        atomic_write_json(&paths.update_dir().join(STATE_FILE), &state).unwrap();
        // New version boots once -> marks applied but keeps identity.
        let (applied, pending) = UpdateStore::open(&paths, "0.2.0", 1000).unwrap();
        assert!(pending.is_none());
        assert_eq!(applied.state.state, "idle");
        // Helper rolls back and writes failed.json before relaunching old exe.
        atomic_write_json(
            &paths.update_dir().join(FAILED_FILE),
            &FailedMarker {
                plan_id: "upd_x".into(),
                version: "0.2.0".into(),
                reason: "apply_failed".into(),
            },
        )
        .unwrap();
        let (rolled, pending) = UpdateStore::open(&paths, "0.1.0", 2000).unwrap();
        let failure = pending.unwrap();
        assert_eq!(failure.offer_id, "up_1");
        assert_eq!(failure.version, "0.2.0");
        assert_eq!(failure.target, "windows-x86_64");
        assert_eq!(failure.reason, "apply_failed");
        assert_eq!(rolled.state.suppressed_version, "0.2.0");
        assert_eq!(rolled.state.suppressed_artifact_id, "art_1");
    }

    #[test]
    fn state_store_marks_applied_and_suppresses_failed_restart() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut state = UpdateStateFile::default();
        state.target_version = "0.2.0".into();
        state.offer_id = "up_1".into();
        state.artifact_id = "art_1".into();
        state.target = "windows-x86_64".into();
        state.state = "restarting".into();
        state.size_bytes = 10;
        atomic_write_json(&paths.update_dir().join(STATE_FILE), &state).unwrap();
        let (store, pending) = UpdateStore::open(&paths, "0.2.0", 1000).unwrap();
        assert!(pending.is_none());
        assert_eq!(store.state.last_result, "applied");
        assert_eq!(store.state.state, "idle");
        assert_eq!(store.state.target_version, "0.2.0");
        assert_eq!(store.state.offer_id, "up_1");
        assert_eq!(store.state.artifact_id, "art_1");
        assert_eq!(store.state.reason, "applied");

        state.state = "restarting".into();
        atomic_write_json(&paths.update_dir().join(STATE_FILE), &state).unwrap();
        atomic_write_json(
            &paths.update_dir().join(FAILED_FILE),
            &FailedMarker {
                plan_id: "upd_x".into(),
                version: "0.2.0".into(),
                reason: "apply_failed".into(),
            },
        )
        .unwrap();
        let (store, pending) = UpdateStore::open(&paths, "0.1.0", 1000).unwrap();
        let failure = pending.unwrap();
        assert_eq!(failure.state, "failed");
        assert_eq!(failure.reason, "apply_failed");
        assert_eq!(store.state.suppressed_version, "0.2.0");
        assert_eq!(store.state.suppressed_artifact_id, "art_1");
        assert!(store.state.pending_failure);
    }
}
