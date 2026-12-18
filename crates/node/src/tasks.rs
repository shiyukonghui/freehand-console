use crate::backend::sha256_file;
use crate::snapshot::TaskSnapshot;
use crate::storage::{RuntimePaths, atomic_write_json, read_json};
use fh_protocol::messages::{ResultArtifact, WorkspaceFinished};
use fh_protocol::secret::SecretString;
use fh_protocol::sign::sha256_hex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskRecord {
    pub task_id: String,
    pub request_id: String,
    pub backend_id: String,
    pub revision: u64,
    /// accepted | running | finishing | finished | cancelled | interrupted
    pub state: String,
    #[serde(default)]
    pub slot_id: Option<String>,
    #[serde(default)]
    pub accepted_at_ms: i64,
    #[serde(default)]
    pub started_at_ms: Option<i64>,
    #[serde(default)]
    pub finished_at_ms: Option<i64>,
    #[serde(default)]
    pub session_dir: Option<String>,
    #[serde(default)]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<WorkspaceFinished>,
}

pub struct TaskStore {
    paths: RuntimePaths,
    records: HashMap<String, TaskRecord>,
}

impl TaskStore {
    pub fn open(paths: &RuntimePaths) -> Result<Self, String> {
        let dir = paths.ledger_dir().join("tasks");
        fs::create_dir_all(&dir).map_err(|e| format!("create task ledger: {e}"))?;
        let mut records = HashMap::new();
        for entry in fs::read_dir(&dir)
            .map_err(|e| format!("read task ledger: {e}"))?
            .flatten()
        {
            if entry.path().extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            if let Some(record) = read_json::<TaskRecord>(&entry.path())? {
                records.insert(record.task_id.clone(), record);
            }
        }
        Ok(Self {
            paths: paths.clone(),
            records,
        })
    }

    fn file_for(&self, task_id: &str) -> PathBuf {
        self.paths
            .ledger_dir()
            .join("tasks")
            .join(format!("{}.json", sha256_hex(task_id.as_bytes())))
    }

    pub fn get(&self, task_id: &str) -> Option<&TaskRecord> {
        self.records.get(task_id)
    }

    pub fn by_request(&self, request_id: &str) -> Option<&TaskRecord> {
        self.records
            .values()
            .find(|record| record.request_id == request_id)
    }

    pub fn put(&mut self, record: TaskRecord) -> Result<(), String> {
        atomic_write_json(&self.file_for(&record.task_id), &record)?;
        self.records.insert(record.task_id.clone(), record);
        Ok(())
    }

    pub fn set_state(
        &mut self,
        task_id: &str,
        state: &str,
        now_ms: i64,
        detail: Option<String>,
    ) -> Result<(), String> {
        let Some(record) = self.records.get_mut(task_id) else {
            return Err("unknown task".to_owned());
        };
        record.state = state.to_owned();
        if state == "running" && record.started_at_ms.is_none() {
            record.started_at_ms = Some(now_ms);
        }
        if matches!(state, "finished" | "cancelled" | "interrupted") {
            record.finished_at_ms = Some(now_ms);
        }
        if detail.is_some() {
            record.detail = detail;
        }
        let record = record.clone();
        atomic_write_json(&self.file_for(task_id), &record)?;
        Ok(())
    }

    /// Mark tasks that were running before a crash as interrupted. Returns the
    /// interrupted records so the runtime can synthesize an outbox result.
    pub fn recover_interrupted(&mut self, now_ms: i64) -> Result<Vec<TaskRecord>, String> {
        let mut interrupted = Vec::new();
        let ids: Vec<String> = self
            .records
            .values()
            .filter(|record| matches!(record.state.as_str(), "accepted" | "running" | "finishing"))
            .map(|record| record.task_id.clone())
            .collect();
        for id in ids {
            self.set_state(
                &id,
                "interrupted",
                now_ms,
                Some("node restarted before terminal report was recorded".into()),
            )?;
            if let Some(record) = self.records.get(&id) {
                interrupted.push(record.clone());
            }
        }
        Ok(interrupted)
    }

    pub fn snapshot(&self) -> Vec<TaskSnapshot> {
        let mut out: Vec<TaskSnapshot> = self
            .records
            .values()
            .map(|record| TaskSnapshot {
                task_id: record.task_id.clone(),
                request_id: record.request_id.clone(),
                state: record.state.clone(),
                slot_id: record.slot_id.clone(),
                started_at_ms: record.started_at_ms,
                finished_at_ms: record.finished_at_ms,
                detail: record.detail.clone(),
            })
            .collect();
        out.sort_by(|a, b| a.task_id.cmp(&b.task_id));
        out
    }
}

/// Map a whitelisted role to its actual host-side relative path inside the
/// session. The wire artifact path stays a logical name and must never be
/// joined directly to the session directory.
pub fn artifact_session_path(session_dir: &Path, role: &str) -> Option<PathBuf> {
    match role {
        "result" => Some(session_dir.join("log").join("result.md")),
        "meta" => Some(session_dir.join(".state").join("meta.json")),
        "journal" => {
            let jsonl = session_dir.join("log").join("journal.jsonl");
            if jsonl.exists() {
                Some(jsonl)
            } else {
                Some(session_dir.join("log").join("journal.log"))
            }
        }
        _ => None,
    }
}

/// Whitelist capture by role, never by arbitrary filename. Host absolute paths
/// are not included in ResultArtifact.path; only the logical relative name is.
pub fn collect_artifacts(session_dir: &Path) -> Result<Vec<ResultArtifact>, String> {
    let mut out = Vec::new();
    let mut candidates: Vec<(&str, &str, &str)> = vec![
        ("result", "log/result.md", "result.md"),
        ("meta", ".state/meta.json", ".state/meta.json"),
    ];
    // freehand-mbt writes structured JSONL journals; older fixtures used
    // journal.log. Capture exactly one journal role, preferring the real file.
    if session_dir.join("log/journal.jsonl").exists() {
        candidates.push(("journal", "log/journal.jsonl", "log/journal.jsonl"));
    } else {
        candidates.push(("journal", "log/journal.log", "log/journal.log"));
    }
    for (role, relative, logical) in candidates {
        let path = session_dir.join(relative);
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(format!("stat artifact {relative}: {error}")),
        };
        if !meta.file_type().is_file() {
            continue;
        }
        let (digest, size) = sha256_file(&path)?;
        out.push(ResultArtifact {
            role: role.to_owned(),
            path: logical.to_owned(),
            digest,
            size,
        });
    }
    out.sort_by(|a, b| a.role.cmp(&b.role));
    Ok(out)
}

pub fn session_digest(artifacts: &[ResultArtifact]) -> String {
    let mut sorted: Vec<&ResultArtifact> = artifacts.iter().collect();
    sorted.sort_by(|a, b| a.role.cmp(&b.role));
    let joined = sorted
        .iter()
        .map(|artifact| format!("{}:{}", artifact.role, artifact.digest))
        .collect::<Vec<_>>()
        .join("\n");
    sha256_hex(joined.as_bytes())
}

/// Exact-byte credential scan over the whitelisted candidates. This is a
/// best-effort secondary control; role whitelisting is the primary boundary.
pub fn contains_credential(
    session_dir: &Path,
    artifacts: &[ResultArtifact],
    secrets: &[&SecretString],
) -> Result<bool, String> {
    let needles: Vec<&[u8]> = secrets
        .iter()
        .filter(|secret| !secret.is_empty())
        .map(|secret| secret.expose().as_bytes())
        .collect();
    if needles.is_empty() {
        return Ok(false);
    }
    for artifact in artifacts {
        let Some(path) = artifact_session_path(session_dir, &artifact.role) else {
            continue;
        };
        let mut file = fs::File::open(&path).map_err(|e| format!("scan {}: {e}", artifact.path))?;
        let mut overlap = Vec::new();
        let mut buffer = [0u8; 64 * 1024];
        loop {
            let read = file
                .read(&mut buffer)
                .map_err(|e| format!("scan {}: {e}", artifact.path))?;
            if read == 0 {
                break;
            }
            let mut window = overlap;
            window.extend_from_slice(&buffer[..read]);
            for needle in &needles {
                if window.windows(needle.len()).any(|part| part == *needle) {
                    return Ok(true);
                }
            }
            let keep = needles
                .iter()
                .map(|n| n.len())
                .max()
                .unwrap_or(1)
                .saturating_sub(1);
            if window.len() > keep {
                overlap = window[window.len() - keep..].to_vec();
            } else {
                overlap = window;
            }
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whitelist_capture_and_session_digest_ignore_excluded_files() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("log")).unwrap();
        fs::create_dir_all(dir.path().join(".state")).unwrap();
        fs::create_dir_all(dir.path().join(".trace")).unwrap();
        fs::write(dir.path().join("log/result.md"), "# done\n").unwrap();
        fs::write(dir.path().join(".state/meta.json"), "{\"status\":\"done\"}").unwrap();
        fs::write(dir.path().join("log/journal.log"), "line\n").unwrap();
        fs::write(dir.path().join("config.json"), "secret").unwrap();
        fs::write(dir.path().join(".trace/trace.json"), "trace").unwrap();
        let a = collect_artifacts(dir.path()).unwrap();
        assert_eq!(
            a.iter().map(|x| x.role.as_str()).collect::<Vec<_>>(),
            vec!["journal", "meta", "result"]
        );
        assert!(
            a.iter()
                .all(|x| !x.path.contains(dir.path().to_string_lossy().as_ref()))
        );
        assert_eq!(
            session_digest(&a),
            session_digest(&a.iter().cloned().rev().collect::<Vec<_>>())
        );
        assert!(
            !a.iter()
                .any(|x| x.path.contains("config") || x.path.contains("trace"))
        );
    }

    #[test]
    fn credential_scan_finds_value_split_across_chunks_and_not_absent_value() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("log")).unwrap();
        let mut content = vec![b'x'; 64 * 1024 - 3];
        content.extend_from_slice(b"secret-value-123");
        fs::write(dir.path().join("log/result.md"), content).unwrap();
        let artifacts = collect_artifacts(dir.path()).unwrap();
        let secret = SecretString::new("secret-value-123");
        assert!(contains_credential(dir.path(), &artifacts, &[&secret]).unwrap());
        let other = SecretString::new("not-present");
        assert!(!contains_credential(dir.path(), &artifacts, &[&other]).unwrap());
    }

    #[test]
    fn task_records_survive_restart_and_recover_running_tasks() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut store = TaskStore::open(&paths).unwrap();
        store
            .put(TaskRecord {
                task_id: "t_1".into(),
                request_id: "r_1".into(),
                backend_id: "gvx".into(),
                revision: 1,
                state: "running".into(),
                slot_id: Some("slot-1".into()),
                accepted_at_ms: 1,
                started_at_ms: Some(2),
                finished_at_ms: None,
                session_dir: None,
                detail: None,
                workspace: None,
            })
            .unwrap();
        let mut reopened = TaskStore::open(&paths).unwrap();
        let interrupted = reopened.recover_interrupted(10).unwrap();
        assert_eq!(interrupted.len(), 1);
        assert_eq!(reopened.get("t_1").unwrap().state, "interrupted");
        assert_eq!(reopened.by_request("r_1").unwrap().task_id, "t_1");
    }
}
