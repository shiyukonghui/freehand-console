use crate::snapshot::{ActiveBackendSnapshot, RevisionSnapshot};
use crate::storage::{
    RuntimePaths, atomic_write, atomic_write_json, directory_bytes, read_json, safe_join,
};
use fh_protocol::manifest::{Artifact, Manifest, validate_digest, verify_manifest_bytes};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ActiveFile {
    pub backend_id: String,
    pub revision: u64,
    pub high_water: u64,
    #[serde(default)]
    pub previous: Option<u64>,
    pub activated_at_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RevisionRecord {
    pub backend_id: String,
    pub revision: u64,
    pub state: String,
    #[serde(default)]
    pub retired: bool,
    #[serde(default)]
    pub health: Option<String>,
    pub expires_at: i64,
    #[serde(default)]
    pub installed_at_ms: Option<i64>,
    #[serde(default)]
    pub bytes_on_disk: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct IndexFile {
    schema: u32,
    #[serde(default)]
    revisions: Vec<RevisionRecord>,
    #[serde(default)]
    tombstones: Vec<String>,
}

pub struct BackendStore {
    paths: RuntimePaths,
    active: Option<ActiveFile>,
    index: IndexFile,
}

impl BackendStore {
    pub fn open(paths: &RuntimePaths) -> Result<Self, String> {
        let active = read_json::<ActiveFile>(&paths.backend_dir().join("active.json"))?;
        let index = read_json::<IndexFile>(&paths.backend_dir().join("index.json"))?
            .filter(|value| value.schema == 1)
            .unwrap_or(IndexFile {
                schema: 1,
                revisions: Vec::new(),
                tombstones: Vec::new(),
            });
        let store = Self {
            paths: paths.clone(),
            active,
            index,
        };
        Ok(store)
    }

    pub fn active(&self) -> Option<&ActiveFile> {
        self.active.as_ref()
    }

    pub fn record(&self, backend_id: &str, revision: u64) -> Option<&RevisionRecord> {
        self.index
            .revisions
            .iter()
            .find(|record| record.backend_id == backend_id && record.revision == revision)
    }

    pub fn is_tombstoned(&self, backend_id: &str, revision: u64) -> bool {
        self.index
            .tombstones
            .iter()
            .any(|key| key == &format!("{backend_id}:{revision}"))
    }

    pub fn staging_dir(&self, revision: u64) -> PathBuf {
        self.paths
            .backend_dir()
            .join("staging")
            .join(revision.to_string())
    }

    pub fn revision_dir(&self, revision: u64) -> PathBuf {
        self.paths
            .backend_dir()
            .join("revisions")
            .join(revision.to_string())
    }

    fn save_index(&self) -> Result<(), String> {
        atomic_write_json(&self.paths.backend_dir().join("index.json"), &self.index)
    }

    /// Validate that the recorded active revision still has an installed
    /// manifest and artifact files matching the manifest sizes. If an operator
    /// deleted/corrupted the old revision directory, drop the active pointer,
    /// mark the record rejected and remove the broken revision so the next
    /// backend.offer can download a clean copy instead of advertising a bogus
    /// ready slot.
    pub fn repair_active_storage(&mut self, scheduler_pub: Option<&str>) -> Result<bool, String> {
        let Some(active) = self.active.clone() else {
            return Ok(false);
        };
        let Some(record_index) = self.index.revisions.iter().position(|record| {
            record.backend_id == active.backend_id && record.revision == active.revision
        }) else {
            self.active = None;
            let _ = fs::remove_file(self.paths.backend_dir().join("active.json"));
            return Ok(true);
        };
        let record = self.index.revisions[record_index].clone();
        let mut valid = !record.retired && matches!(record.state.as_str(), "active" | "installed");
        if valid {
            let revision_dir = self.revision_dir(active.revision);
            let raw = match fs::read(revision_dir.join("manifest.json")) {
                Ok(raw) => raw,
                Err(_) => {
                    valid = false;
                    Vec::new()
                }
            };
            if valid {
                let manifest: Result<Manifest, String> =
                    match scheduler_pub {
                        Some(public_key) => verify_manifest_bytes(&raw, public_key)
                            .map_err(|error| error.to_string()),
                        None => serde_json::from_slice::<Manifest>(&raw)
                            .map_err(|error| error.to_string()),
                    };
                match manifest {
                    Ok(manifest)
                        if manifest.backend_id == active.backend_id
                            && manifest.revision == active.revision =>
                    {
                        for artifact in &manifest.artifacts {
                            let relative = match manifest.artifact_relative_path(artifact) {
                                Ok(relative) => relative,
                                Err(_) => {
                                    valid = false;
                                    break;
                                }
                            };
                            let path = match safe_join(&revision_dir.join("artifacts"), &relative) {
                                Ok(path) => path,
                                Err(_) => {
                                    valid = false;
                                    break;
                                }
                            };
                            match fs::metadata(&path) {
                                Ok(meta) if meta.is_file() && meta.len() == artifact.size => {}
                                _ => {
                                    valid = false;
                                    break;
                                }
                            }
                        }
                    }
                    _ => valid = false,
                }
            }
        }
        if valid {
            return Ok(false);
        }
        self.active = None;
        let _ = fs::remove_file(self.paths.backend_dir().join("active.json"));
        self.index.revisions[record_index].state = "rejected".to_owned();
        self.index.revisions[record_index].health = Some("missing_files".to_owned());
        self.save_index()?;
        remove_dir_if_exists(&self.revision_dir(active.revision))?;
        Ok(true)
    }

    /// Verify an offer's manifest using the pinned scheduler key and record it
    /// in staging. No artifact from an unsigned manifest is written.
    pub fn receive_offer(
        &mut self,
        manifest_value: &Value,
        scheduler_pub: &str,
    ) -> Result<Manifest, String> {
        let raw =
            serde_json::to_vec(manifest_value).map_err(|e| format!("manifest encode: {e}"))?;
        let manifest = verify_manifest_bytes(&raw, scheduler_pub).map_err(|e| e.to_string())?;
        if self.is_tombstoned(&manifest.backend_id, manifest.revision) {
            return Err("revision was removed and cannot be recreated".to_owned());
        }
        if let Some(existing) = self.record(&manifest.backend_id, manifest.revision) {
            if existing.backend_id != manifest.backend_id {
                return Err("revision number belongs to another backend".to_owned());
            }
            if existing.state == "active" || existing.state == "installed" {
                return Ok(manifest);
            }
        } else if self
            .index
            .revisions
            .iter()
            .any(|record| record.revision == manifest.revision)
        {
            return Err("revision number belongs to another backend".to_owned());
        }
        let staging = self.staging_dir(manifest.revision);
        fs::create_dir_all(staging.join("artifacts"))
            .map_err(|e| format!("create staging: {e}"))?;
        atomic_write(&staging.join("manifest.json"), &raw)?;
        upsert_record(
            &mut self.index.revisions,
            RevisionRecord {
                backend_id: manifest.backend_id.clone(),
                revision: manifest.revision,
                state: "offered".to_owned(),
                retired: manifest.retired,
                health: None,
                expires_at: manifest.expires_at,
                installed_at_ms: None,
                bytes_on_disk: 0,
            },
        );
        self.save_index()?;
        Ok(manifest)
    }

    /// Decode inline artifacts carried by an offer. The entries are expected to
    /// be {role, name, data(base64)} and must match signed manifest entries.
    pub fn apply_inline(&mut self, manifest: &Manifest, inline: &Value) -> Result<(), String> {
        let Value::Array(items) = inline else {
            if inline.is_null() {
                return Ok(());
            }
            return Err("backend.offer inline must be an array".to_owned());
        };
        use base64::Engine as _;
        for item in items {
            let role = item
                .get("role")
                .and_then(Value::as_str)
                .ok_or("inline role missing")?;
            let name = item
                .get("name")
                .and_then(Value::as_str)
                .ok_or("inline name missing")?;
            let data = item
                .get("data")
                .and_then(Value::as_str)
                .ok_or("inline data missing")?;
            let artifact = manifest
                .artifact(role, name)
                .ok_or("inline artifact is not in the signed manifest")?;
            if artifact.transport != "inline" {
                return Err("inline artifact transport mismatch".to_owned());
            }
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(data)
                .map_err(|_| "inline artifact is not valid base64".to_owned())?;
            if bytes.len() as u64 != artifact.size {
                return Err("inline artifact size does not match manifest".to_owned());
            }
            let digest = format!("sha256:{}", hex::encode(Sha256::digest(&bytes)));
            if digest != artifact.digest {
                return Err("inline artifact digest does not match manifest".to_owned());
            }
            let relative = manifest
                .artifact_relative_path(artifact)
                .map_err(|e| e.to_string())?;
            let dest = safe_join(
                &self.staging_dir(manifest.revision).join("artifacts"),
                &relative,
            )?;
            atomic_write(&dest, &bytes)?;
        }
        Ok(())
    }

    pub fn manifest_staged(&self, revision: u64, scheduler_pub: &str) -> Result<Manifest, String> {
        let raw = fs::read(self.staging_dir(revision).join("manifest.json"))
            .map_err(|_| "revision manifest is not staged".to_owned())?;
        verify_manifest_bytes(&raw, scheduler_pub).map_err(|e| e.to_string())
    }

    pub fn installed_manifest(
        &self,
        revision: u64,
        scheduler_pub: &str,
    ) -> Result<Manifest, String> {
        let raw = fs::read(self.revision_dir(revision).join("manifest.json"))
            .map_err(|_| "revision manifest is not installed".to_owned())?;
        verify_manifest_bytes(&raw, scheduler_pub).map_err(|e| e.to_string())
    }

    pub fn discard_staging(&mut self, backend_id: &str, revision: u64) -> Result<(), String> {
        let staging = self.staging_dir(revision);
        remove_dir_if_exists(&staging)?;
        if let Some(record) = self
            .index
            .revisions
            .iter_mut()
            .find(|record| record.backend_id == backend_id && record.revision == revision)
        {
            if !matches!(record.state.as_str(), "active" | "installed") {
                record.state = "rejected".to_owned();
                record.health = Some("rejected".to_owned());
            }
        }
        self.save_index()
    }

    /// Verify every artifact, create effective/config.json from the immutable
    /// template plus signed model config, and mark the revision staged.
    pub fn commit(
        &mut self,
        backend_id: &str,
        revision: u64,
        scheduler_pub: &str,
    ) -> Result<(), String> {
        let record = self
            .record(backend_id, revision)
            .ok_or_else(|| "unknown revision".to_owned())?
            .clone();
        if self.is_tombstoned(backend_id, revision) {
            return Err("revision was removed".to_owned());
        }
        if record.state == "staged" || record.state == "installed" || record.state == "active" {
            return Ok(());
        }
        let manifest = self.manifest_staged(revision, scheduler_pub)?;
        if manifest.backend_id != backend_id {
            return Err("backend_id mismatch".to_owned());
        }
        let artifact_root = self.staging_dir(revision).join("artifacts");
        verify_artifacts(&manifest, &artifact_root)?;
        write_effective(
            &manifest,
            &artifact_root,
            &self.staging_dir(revision).join("effective"),
        )?;
        let bytes_on_disk = directory_bytes(&self.staging_dir(revision));
        upsert_record(
            &mut self.index.revisions,
            RevisionRecord {
                state: "staged".to_owned(),
                health: Some("unverified".to_owned()),
                bytes_on_disk,
                ..record
            },
        );
        self.save_index()
    }

    /// Probe the staged rungvx runner after commit and before activation.
    pub fn staged_runner(&self, revision: u64, scheduler_pub: &str) -> Result<PathBuf, String> {
        let manifest = self.manifest_staged(revision, scheduler_pub)?;
        let artifact = manifest
            .artifacts
            .iter()
            .find(|artifact| artifact.role == "rungvx")
            .ok_or("manifest has no rungvx artifact")?;
        Ok(safe_join(
            &self.staging_dir(revision).join("artifacts"),
            &manifest
                .artifact_relative_path(artifact)
                .map_err(|e| e.to_string())?,
        )?)
    }

    /// Activate a staged revision after the caller has completed the health
    /// probe. Explicit downgrades are refused unless allow_rollback is set by
    /// the local health rollback path.
    pub fn activate(
        &mut self,
        backend_id: &str,
        revision: u64,
        scheduler_pub: &str,
        now_ms: i64,
        allow_rollback: bool,
    ) -> Result<ActiveFile, String> {
        let record = self
            .record(backend_id, revision)
            .ok_or_else(|| "unknown revision".to_owned())?
            .clone();
        if record.retired {
            return Err("revision_retired".to_owned());
        }
        if self.is_tombstoned(backend_id, revision) {
            return Err("revision was removed".to_owned());
        }
        let high_water = self.active.as_ref().map(|a| a.high_water).unwrap_or(0);
        if !allow_rollback
            && revision <= high_water
            && self.active.as_ref().is_none_or(|a| a.revision != revision)
        {
            return Err("revision_downgrade".to_owned());
        }
        let staging = self.staging_dir(revision);
        let installed = self.revision_dir(revision);
        if record.state == "staged" {
            let manifest = self.manifest_staged(revision, scheduler_pub)?;
            verify_artifacts(&manifest, &staging.join("artifacts"))?;
            if installed.exists() {
                return Err("revision directory already exists".to_owned());
            }
            fs::rename(&staging, &installed).map_err(|e| format!("install revision: {e}"))?;
        } else if record.state != "installed" && record.state != "active" {
            return Err("revision is not staged".to_owned());
        }
        let previous = self
            .active
            .as_ref()
            .map(|active| active.revision)
            .filter(|old| *old != revision);
        let next = ActiveFile {
            backend_id: backend_id.to_owned(),
            revision,
            high_water: high_water.max(revision),
            previous,
            activated_at_ms: now_ms,
        };
        atomic_write_json(&self.paths.backend_dir().join("active.json"), &next)?;
        if let Some(old) = self
            .active
            .as_ref()
            .filter(|old| old.revision != revision)
            .cloned()
        {
            if let Some(record) = self
                .index
                .revisions
                .iter_mut()
                .find(|r| r.backend_id == old.backend_id && r.revision == old.revision)
                && record.state == "active"
            {
                record.state = "installed".to_owned();
            }
        }
        upsert_record(
            &mut self.index.revisions,
            RevisionRecord {
                state: "active".to_owned(),
                health: Some("ok".to_owned()),
                installed_at_ms: Some(now_ms),
                bytes_on_disk: directory_bytes(&installed),
                ..record
            },
        );
        self.active = Some(next.clone());
        self.save_index()?;
        Ok(next)
    }

    pub fn mark_health_failed(
        &mut self,
        backend_id: &str,
        revision: u64,
    ) -> Result<Option<u64>, String> {
        let Some(active) = self.active.clone() else {
            return Ok(None);
        };
        if active.backend_id != backend_id || active.revision != revision {
            return Ok(None);
        }
        let Some(previous) = active.previous else {
            return Ok(None);
        };
        let Some(prev_record) = self.record(backend_id, previous).cloned() else {
            return Ok(None);
        };
        if prev_record.retired || self.is_tombstoned(backend_id, previous) {
            return Ok(None);
        }
        let next = ActiveFile {
            backend_id: backend_id.to_owned(),
            revision: previous,
            high_water: active.high_water,
            previous: Some(active.revision),
            activated_at_ms: 0,
        };
        atomic_write_json(&self.paths.backend_dir().join("active.json"), &next)?;
        for record in &mut self.index.revisions {
            if record.backend_id == backend_id {
                if record.revision == active.revision {
                    record.state = "installed".to_owned();
                    record.health = Some("failed".to_owned());
                } else if record.revision == previous {
                    record.state = "active".to_owned();
                }
            }
        }
        self.active = Some(next);
        self.save_index()?;
        Ok(Some(previous))
    }

    pub fn retire(&mut self, backend_id: &str, revision: u64) -> Result<Vec<String>, String> {
        let Some(record) = self
            .index
            .revisions
            .iter_mut()
            .find(|record| record.backend_id == backend_id && record.revision == revision)
        else {
            return Err("unknown revision".to_owned());
        };
        record.retired = true;
        record.health = Some("retired".to_owned());
        self.save_index()?;
        Ok(Vec::new())
    }

    /// Delete a non-active, non-busy revision. The caller owns the busy check
    /// and cancellation of downloads.
    pub fn remove_revision(&mut self, backend_id: &str, revision: u64) -> Result<u64, String> {
        if let Some(active) = &self.active
            && active.backend_id == backend_id
            && active.revision == revision
        {
            return Err("backend_in_use: active revision cannot be removed".to_owned());
        }
        let revision_dir = self.revision_dir(revision);
        let staging = self.staging_dir(revision);
        let bytes = directory_bytes(&revision_dir).saturating_add(directory_bytes(&staging));
        remove_dir_if_exists(&revision_dir)?;
        remove_dir_if_exists(&staging)?;
        self.index
            .revisions
            .retain(|record| !(record.backend_id == backend_id && record.revision == revision));
        let key = format!("{backend_id}:{revision}");
        if !self.index.tombstones.contains(&key) {
            self.index.tombstones.push(key);
        }
        self.save_index()?;
        Ok(bytes)
    }

    pub fn staging_bytes(&self, revision: u64) -> u64 {
        directory_bytes(&self.staging_dir(revision))
    }

    pub fn snapshot_revisions(&self) -> Vec<RevisionSnapshot> {
        self.index
            .revisions
            .iter()
            .map(|record| RevisionSnapshot {
                backend_id: record.backend_id.clone(),
                revision: record.revision,
                state: record.state.clone(),
                retired: record.retired,
                health: record.health.clone(),
                expires_at: Some(record.expires_at),
                bytes_on_disk: record.bytes_on_disk,
                downloads: Vec::new(),
            })
            .collect()
    }

    pub fn snapshot_active(&self) -> Option<ActiveBackendSnapshot> {
        self.active.as_ref().map(|active| ActiveBackendSnapshot {
            backend_id: active.backend_id.clone(),
            revision: active.revision,
            installed: true,
            retired: self
                .record(&active.backend_id, active.revision)
                .is_some_and(|record| record.retired),
            lease_state: "active".to_owned(),
            reason: None,
        })
    }
}

fn remove_dir_if_exists(path: &Path) -> Result<(), String> {
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("remove {}: {error}", path.display())),
    }
}

fn upsert_record(records: &mut Vec<RevisionRecord>, record: RevisionRecord) {
    if let Some(existing) = records
        .iter_mut()
        .find(|r| r.backend_id == record.backend_id && r.revision == record.revision)
    {
        *existing = record;
    } else {
        records.push(record);
    }
}

pub fn sha256_file(path: &Path) -> Result<(String, u64), String> {
    let mut file = fs::File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut size = 0u64;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|e| format!("read {}: {e}", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        size = size.saturating_add(read as u64);
    }
    Ok((format!("sha256:{}", hex::encode(hasher.finalize())), size))
}

pub fn verify_artifacts(manifest: &Manifest, artifact_root: &Path) -> Result<(), String> {
    for artifact in &manifest.artifacts {
        validate_digest(&artifact.digest).map_err(|e| e.to_string())?;
        let relative = manifest
            .artifact_relative_path(artifact)
            .map_err(|e| e.to_string())?;
        let path = safe_join(artifact_root, &relative)?;
        let meta = fs::symlink_metadata(&path)
            .map_err(|_| format!("artifact {}:{} is missing", artifact.role, artifact.name))?;
        if !meta.file_type().is_file() {
            return Err(format!(
                "artifact {}:{} is not a regular file",
                artifact.role, artifact.name
            ));
        }
        let (digest, size) = sha256_file(&path)?;
        if size != artifact.size || digest != artifact.digest {
            return Err(format!(
                "artifact {}:{} failed integrity check",
                artifact.role, artifact.name
            ));
        }
    }
    Ok(())
}

/// Build effective/config.json. Template files in artifacts/ remain untouched.
/// Model keys from the signed manifest always win over template values.
pub fn write_effective(
    manifest: &Manifest,
    artifact_root: &Path,
    effective: &Path,
) -> Result<(), String> {
    fs::create_dir_all(effective).map_err(|e| format!("create effective dir: {e}"))?;
    let template = artifact_root.join("template");
    let mut config = if template.join("config.json").exists() {
        let bytes = fs::read(template.join("config.json"))
            .map_err(|e| format!("read template config: {e}"))?;
        serde_json::from_slice::<Value>(&bytes).map_err(|e| format!("template config.json: {e}"))?
    } else {
        Value::Object(serde_json::Map::new())
    };
    let object = config
        .as_object_mut()
        .ok_or("template config.json must be a JSON object")?;
    // The workload consumes model parameters (reasoning effort, turn limits,
    // streaming switches, etc.) at the top level of config.json. Merge the
    // signed params object first, then apply the model identity fields last so
    // a template or params entry can never redirect the signed model config.
    if let Some(params) = manifest.model.params.as_object() {
        for (key, value) in params {
            object.insert(key.clone(), value.clone());
        }
    }
    object.remove("params");
    object.insert(
        "api_base".into(),
        Value::String(manifest.model.api_base.clone()),
    );
    object.insert("model".into(), Value::String(manifest.model.model.clone()));
    object.insert(
        "provider".into(),
        Value::String(manifest.model.provider.clone()),
    );
    object.insert(
        "api_key_env".into(),
        Value::String(manifest.model.api_key_env.clone()),
    );
    atomic_write_json(&effective.join("config.json"), &config)?;
    let prompt = template.join("prompt.md");
    if prompt.exists() {
        let bytes = fs::read(&prompt).map_err(|e| format!("read prompt.md: {e}"))?;
        atomic_write(&effective.join("prompt.md"), &bytes)?;
    }
    Ok(())
}

pub fn artifact_paths(
    manifest: &Manifest,
    root: &Path,
) -> Result<HashMap<(String, String), PathBuf>, String> {
    let mut map = HashMap::new();
    for artifact in &manifest.artifacts {
        let relative = manifest
            .artifact_relative_path(artifact)
            .map_err(|e| e.to_string())?;
        map.insert(
            (artifact.role.clone(), artifact.name.clone()),
            safe_join(root, &relative)?,
        );
    }
    Ok(map)
}

pub fn artifact_in<'a>(
    manifest: &'a Manifest,
    role: &str,
    name: &str,
) -> Result<&'a Artifact, String> {
    manifest
        .artifact(role, name)
        .ok_or_else(|| "artifact is not in the signed manifest".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;
    use fh_protocol::manifest::{Artifact, ModelConfig};
    use fh_protocol::sign::{sign_bytes, signing_public_key_hex};
    use serde_json::json;

    fn make_manifest(seed: &str, rev: u64, artifact_bytes: &[u8]) -> Value {
        let digest = format!("sha256:{}", hex::encode(Sha256::digest(artifact_bytes)));
        let mut manifest = Manifest {
            v: 1,
            backend_id: "gvx-test".into(),
            revision: rev,
            kind: "gvx".into(),
            created: 100,
            expires_at: 100_000,
            retired: false,
            artifacts: vec![Artifact {
                role: "rungvx".into(),
                name: "rungvx.bin".into(),
                digest,
                size: artifact_bytes.len() as u64,
                transport: "inline".into(),
                meta: None,
            }],
            model: ModelConfig {
                api_base: "https://model".into(),
                model: "m".into(),
                provider: "p".into(),
                params: json!({"temperature": 1}),
                api_key_env: "MODEL_KEY".into(),
            },
            sig: String::new(),
        };
        let unsigned = manifest.signed_unsigned_json().unwrap();
        manifest.sig = sign_bytes(seed, unsigned.as_bytes()).unwrap();
        serde_json::to_value(&manifest).unwrap()
    }

    #[test]
    fn offer_commit_activate_checks_integrity_and_signature() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let seed = hex::encode([9u8; 32]);
        let key = signing_public_key_hex(&seed).unwrap();
        let artifact_bytes = b"runner";
        let manifest_value = make_manifest(&seed, 1, artifact_bytes);
        let manifest: Manifest = serde_json::from_value(manifest_value.clone()).unwrap();
        let mut store = BackendStore::open(&paths).unwrap();
        store.receive_offer(&manifest_value, &key).unwrap();
        store
            .apply_inline(
                &manifest,
                &json!([{
                    "role": "rungvx", "name": "rungvx.bin",
                    "data": base64::engine::general_purpose::STANDARD.encode(artifact_bytes)
                }]),
            )
            .unwrap();
        store.commit("gvx-test", 1, &key).unwrap();
        let active = store.activate("gvx-test", 1, &key, 500, false).unwrap();
        assert_eq!(active.revision, 1);
        assert!(
            paths
                .backend_dir()
                .join("revisions/1/effective/config.json")
                .exists()
        );
        let effective: Value = serde_json::from_slice(
            &fs::read(
                paths
                    .backend_dir()
                    .join("revisions/1/effective/config.json"),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(effective["model"], "m");
        assert!(!effective.to_string().contains("api_key_value"));
    }

    #[test]
    fn tampered_artifact_rejects_commit_and_keeps_active() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let seed = hex::encode([4u8; 32]);
        let key = signing_public_key_hex(&seed).unwrap();
        let manifest_value = make_manifest(&seed, 2, b"good");
        let mut store = BackendStore::open(&paths).unwrap();
        store.receive_offer(&manifest_value, &key).unwrap();
        let artifact = paths.backend_dir().join("staging/2/artifacts/rungvx.bin");
        fs::write(&artifact, b"evil").unwrap();
        assert!(
            store
                .commit("gvx-test", 2, &key)
                .unwrap_err()
                .contains("integrity")
        );
        assert!(store.active().is_none());
    }

    #[test]
    fn downgrade_requires_explicit_rollback_and_tombstones_prevent_recreation() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let seed = hex::encode([2u8; 32]);
        let key = signing_public_key_hex(&seed).unwrap();
        let mut store = BackendStore::open(&paths).unwrap();
        for rev in [1u64, 2] {
            let value = make_manifest(&seed, rev, b"runner");
            store.receive_offer(&value, &key).unwrap();
            let artifact = paths
                .backend_dir()
                .join(format!("staging/{rev}/artifacts/rungvx.bin"));
            fs::create_dir_all(artifact.parent().unwrap()).unwrap();
            fs::write(artifact, b"runner").unwrap();
            store.commit("gvx-test", rev, &key).unwrap();
        }
        store.activate("gvx-test", 1, &key, 100, false).unwrap();
        store.activate("gvx-test", 2, &key, 200, false).unwrap();
        assert!(
            store
                .activate("gvx-test", 1, &key, 300, false)
                .unwrap_err()
                .contains("downgrade")
        );
        store.activate("gvx-test", 1, &key, 300, true).unwrap();
        assert_eq!(store.remove_revision("gvx-test", 2).is_ok(), true);
        assert!(
            store
                .receive_offer(&make_manifest(&seed, 2, b"runner"), &key)
                .is_err()
        );
    }
}
