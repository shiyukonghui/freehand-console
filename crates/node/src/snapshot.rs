use crate::storage::{RuntimePaths, atomic_write_json, read_json};
use serde::{Deserialize, Serialize};

pub const STATUS_SCHEMA: u32 = 1;
pub const STATUS_MAX_AGE_MS: i64 = 10_000;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StatusSnapshot {
    pub schema: u32,
    pub node_id: String,
    pub pid: u32,
    pub started_at_ms: i64,
    pub heartbeat_ms: i64,
    #[serde(default)]
    pub draining: bool,
    pub connection: ConnectionSnapshot,
    #[serde(default)]
    pub lease_expires_at: Option<i64>,
    #[serde(default)]
    pub active: Option<ActiveBackendSnapshot>,
    #[serde(default)]
    pub revisions: Vec<RevisionSnapshot>,
    #[serde(default)]
    pub slots: Vec<SlotSnapshot>,
    #[serde(default)]
    pub tasks: Vec<TaskSnapshot>,
    #[serde(default)]
    pub plans: Vec<PlanSnapshot>,
    #[serde(default)]
    pub load: Option<LoadSnapshot>,
    pub update: UpdateSnapshot,
    #[serde(default)]
    pub pending_outbox: usize,
    #[serde(default)]
    pub last_error: Option<String>,
}

impl StatusSnapshot {
    pub fn new(node_id: String, now_ms: i64) -> Self {
        Self {
            schema: STATUS_SCHEMA,
            node_id,
            pid: std::process::id(),
            started_at_ms: now_ms,
            heartbeat_ms: now_ms,
            draining: false,
            connection: ConnectionSnapshot::default(),
            lease_expires_at: None,
            active: None,
            revisions: Vec::new(),
            slots: Vec::new(),
            tasks: Vec::new(),
            plans: Vec::new(),
            load: None,
            update: UpdateSnapshot::default(),
            pending_outbox: 0,
            last_error: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UpdateSnapshot {
    pub available_version: String,
    /// idle | downloading | staged | draining | restarting | failed
    pub state: String,
    pub bytes_downloaded: u64,
    pub size_bytes: u64,
    pub reason: String,
}

impl Default for UpdateSnapshot {
    fn default() -> Self {
        Self {
            available_version: String::new(),
            state: "idle".to_owned(),
            bytes_downloaded: 0,
            size_bytes: 0,
            reason: String::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LoadSnapshot {
    pub cpu_percent: u64,
    pub memory_percent: u64,
    pub memory_used_bytes: u64,
    pub memory_total_bytes: u64,
    pub sampled_at_ms: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ConnectionSnapshot {
    /// disconnected | connecting | awaiting_trust | connected | backoff | attention
    pub state: String,
    #[serde(default)]
    pub detail: Option<String>,
    #[serde(default)]
    pub connected_at_ms: Option<i64>,
    #[serde(default)]
    pub retry_at_ms: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ActiveBackendSnapshot {
    pub backend_id: String,
    pub revision: u64,
    pub installed: bool,
    #[serde(default)]
    pub retired: bool,
    #[serde(default)]
    pub lease_state: String,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RevisionSnapshot {
    pub backend_id: String,
    pub revision: u64,
    /// offered | staging | staged | installed | active | retired | scheduled_remove | removed | rejected
    pub state: String,
    #[serde(default)]
    pub retired: bool,
    #[serde(default)]
    pub health: Option<String>,
    #[serde(default)]
    pub expires_at: Option<i64>,
    #[serde(default)]
    pub bytes_on_disk: u64,
    #[serde(default)]
    pub downloads: Vec<DownloadSnapshot>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DownloadSnapshot {
    pub role: String,
    pub name: String,
    pub offset: u64,
    pub size: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SlotSnapshot {
    pub slot_id: String,
    pub backend_id: String,
    pub revision: u64,
    pub state: String,
    #[serde(default)]
    pub task_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskSnapshot {
    pub task_id: String,
    pub request_id: String,
    pub state: String,
    #[serde(default)]
    pub slot_id: Option<String>,
    #[serde(default)]
    pub started_at_ms: Option<i64>,
    #[serde(default)]
    pub finished_at_ms: Option<i64>,
    #[serde(default)]
    pub detail: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PlanSnapshot {
    pub plan_id: String,
    pub backend_id: String,
    pub revision: u64,
    pub state: String,
    #[serde(default)]
    pub execute_at_ms: Option<i64>,
    #[serde(default)]
    pub bytes_estimate: u64,
}

pub fn write_snapshot(paths: &RuntimePaths, snapshot: &StatusSnapshot) -> Result<(), String> {
    atomic_write_json(&paths.status_file(), snapshot)
}

pub fn read_snapshot(paths: &RuntimePaths) -> Result<Option<StatusSnapshot>, String> {
    let snapshot = read_json::<StatusSnapshot>(&paths.status_file())?;
    if let Some(value) = &snapshot
        && value.schema != STATUS_SCHEMA
    {
        return Err(format!(
            "status snapshot has unsupported schema {}",
            value.schema
        ));
    }
    Ok(snapshot)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapshotHealth {
    Running,
    Stale { age_ms: i64 },
}

pub fn snapshot_health(snapshot: &StatusSnapshot, now_ms: i64, max_age_ms: i64) -> SnapshotHealth {
    let age = now_ms.saturating_sub(snapshot.heartbeat_ms);
    if age > max_age_ms {
        SnapshotHealth::Stale { age_ms: age }
    } else {
        SnapshotHealth::Running
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_round_trip_and_staleness() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        let mut snapshot = StatusSnapshot::new("n_1".into(), 1000);
        snapshot.connection.state = "connected".into();
        snapshot.slots.push(SlotSnapshot {
            slot_id: "slot-1".into(),
            backend_id: "gvx".into(),
            revision: 7,
            state: "ready".into(),
            task_id: None,
        });
        write_snapshot(&paths, &snapshot).unwrap();
        let loaded = read_snapshot(&paths).unwrap().unwrap();
        assert_eq!(loaded, snapshot);
        assert_eq!(
            snapshot_health(&loaded, 5000, STATUS_MAX_AGE_MS),
            SnapshotHealth::Running
        );
        assert_eq!(
            snapshot_health(&loaded, 20_000, STATUS_MAX_AGE_MS),
            SnapshotHealth::Stale { age_ms: 19_000 }
        );
    }

    #[test]
    fn load_snapshot_round_trips_and_missing_field_defaults_to_none() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        let mut snapshot = StatusSnapshot::new("n_1".into(), 1000);
        snapshot.load = Some(LoadSnapshot {
            cpu_percent: 35,
            memory_percent: 62,
            memory_used_bytes: 1063,
            memory_total_bytes: 1718,
            sampled_at_ms: 1000,
        });
        write_snapshot(&paths, &snapshot).unwrap();
        let loaded = read_snapshot(&paths).unwrap().unwrap();
        assert_eq!(loaded.load, snapshot.load);
        let legacy = r#"{"schema":1,"node_id":"n_1","pid":1,"started_at_ms":1,"heartbeat_ms":1,"connection":{"state":"connected"},"update":{"available_version":"","state":"idle","bytes_downloaded":0,"size_bytes":0,"reason":""}}"#;
        let parsed: StatusSnapshot = serde_json::from_str(legacy).unwrap();
        assert_eq!(parsed.load, None);
        let missing_update = r#"{"schema":1,"node_id":"n_1","pid":1,"started_at_ms":1,"heartbeat_ms":1,"connection":{"state":"connected"}}"#;
        assert!(serde_json::from_str::<StatusSnapshot>(missing_update).is_err());
    }
}
