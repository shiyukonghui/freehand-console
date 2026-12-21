use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Hello {
    pub v: u32,
    pub node_id: String,
    pub caps: Vec<String>,
    pub client_nonce: String,
    pub version: String,
    pub target: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct HelloAck {
    pub session_id: String,
    pub conn_id: String,
    pub scheduler_pub: String,
    pub task_pub: String,
    #[serde(default)]
    pub model: Value,
    #[serde(default)]
    pub backend_policy: Value,
    pub server_ts: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TrustPin {
    pub scheduler_fp: String,
    pub task_fp: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ModelProfile {
    pub model: Value,
}

/// The only frame body that may carry a plaintext secret. Never log, persist at
/// rest, or include in snapshots.
#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ModelCredential {
    pub api_key_env: String,
    pub value: String,
    pub expires_at: i64,
}

impl std::fmt::Debug for ModelCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelCredential")
            .field("api_key_env", &self.api_key_env)
            .field("value", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct BackendOffer {
    pub manifest: Value,
    #[serde(default)]
    pub inline: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DownloadGrant {
    pub backend_id: String,
    pub revision: u64,
    pub artifacts: Vec<ArtifactGrant>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ArtifactGrant {
    pub role: String,
    pub name: String,
    pub url: String,
    pub token: String,
    pub expires_at: i64,
    pub digest: String,
    pub size: u64,
}

impl std::fmt::Debug for ArtifactGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArtifactGrant")
            .field("role", &self.role)
            .field("name", &self.name)
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .field("digest", &self.digest)
            .field("size", &self.size)
            .finish()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DownloadRenew {
    pub backend_id: String,
    pub revision: u64,
    pub role: String,
    pub name: String,
    pub digest: String,
    pub offset: u64,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DownloadRenewAck {
    pub url: String,
    pub token: String,
    pub expires_at: i64,
    #[serde(default)]
    pub upper_bound: Option<u64>,
}

impl std::fmt::Debug for DownloadRenewAck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DownloadRenewAck")
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .field("upper_bound", &self.upper_bound)
            .finish()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DownloadedArtifact {
    pub role: String,
    pub name: String,
    pub bytes: u64,
    pub ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendAccept {
    pub backend_id: String,
    pub revision: u64,
    pub missing: Vec<String>,
    pub downloaded: Vec<DownloadedArtifact>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendReject {
    pub backend_id: String,
    pub revision: u64,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendChunkAck {
    pub offset: u64,
    pub verified: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendCommit {
    pub backend_id: String,
    pub revision: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendCommitAck {
    pub state: String,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendActivate {
    pub backend_id: String,
    pub revision: u64,
    pub sig: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendActivateAck {
    pub revision: u64,
    pub health: String,
    pub state: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendRetire {
    pub backend_id: String,
    pub revision: u64,
    pub reason: String,
    pub security: bool,
    pub sig: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendRetireAck {
    pub backend_id: String,
    pub revision: u64,
    pub affected_sandboxes: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendRemovePrepare {
    pub backend_id: String,
    pub revision: u64,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendRemovePlan {
    pub plan_id: String,
    pub nonce: String,
    pub backend_id: String,
    pub revision: u64,
    pub active: bool,
    pub busy: u64,
    pub idle: u64,
    pub bytes_estimate: u64,
    pub affected_sandboxes: Vec<String>,
    pub expires_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendRemoveCommit {
    pub plan_id: String,
    pub nonce: String,
    pub confirm: String,
    pub execute_at: i64,
    pub sig: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendRemoveCancel {
    pub plan_id: String,
    pub sig: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendRemoveAck {
    pub plan_id: String,
    pub backend_id: String,
    pub revision: u64,
    pub state: String,
    #[serde(default)]
    pub bytes_freed: Option<u64>,
    #[serde(default)]
    pub remaining_revisions: Vec<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackendStatus {
    pub active: Option<ActiveRevision>,
    #[serde(default)]
    pub revisions: Vec<Value>,
    #[serde(default)]
    pub downloads: Vec<DownloadProgress>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ActiveRevision {
    pub backend_id: String,
    pub revision: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DownloadProgress {
    pub role: String,
    pub name: String,
    pub offset: u64,
    pub digest: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LeaseExpiry {
    pub expires_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CapacitySlot {
    pub backend_id: String,
    pub revision: u64,
    pub total: u64,
    pub busy: u64,
    pub free: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CapacityUpdate {
    pub node_id: String,
    pub slots: Vec<CapacitySlot>,
    pub ts: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskModelCandidate {
    #[serde(default)]
    pub model_id: i64,
    #[serde(default)]
    pub provider_id: i64,
    pub api_base: String,
    pub model: String,
    pub provider: String,
    pub api_key_env: String,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceCredential {
    pub username: String,
    pub token: String,
    pub expires_at: i64,
}

impl std::fmt::Debug for WorkspaceCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkspaceCredential")
            .field("username", &self.username)
            .field("token", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceGrant {
    pub grant_id: String,
    pub task_id: String,
    pub request_id: String,
    pub conn_id: String,
    pub workspace_id: String,
    pub repo_id: i64,
    pub repo_name: String,
    pub repo_url: String,
    pub base_ref: String,
    pub base_commit: String,
    pub mode: String,
    pub branch: String,
    pub agent_user_id: i64,
    pub agent_account: String,
    pub protected_paths: Vec<String>,
    #[serde(default)]
    pub credential: Option<WorkspaceCredential>,
    pub expires_at: i64,
    pub sig: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceReady {
    pub task_id: String,
    pub request_id: String,
    pub workspace_id: String,
    pub base_commit: String,
    pub branch: String,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskEnvCredential {
    pub name: String,
    pub value: String,
    pub expires_at: i64,
}

impl std::fmt::Debug for TaskEnvCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskEnvCredential")
            .field("name", &self.name)
            .field("value", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskCredential {
    pub task_id: String,
    pub request_id: String,
    pub conn_id: String,
    pub env: Vec<TaskEnvCredential>,
    pub sig: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceFinished {
    pub workspace_id: String,
    pub state: String,
    #[serde(default)]
    pub base_commit: String,
    #[serde(default)]
    pub head_commit: String,
    #[serde(default)]
    pub branch: String,
    #[serde(default)]
    pub error: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskAssign {
    pub task_id: String,
    pub request_id: String,
    pub backend_id: String,
    pub revision: u64,
    pub conn_id: String,
    pub envelope: String,
    pub gateway_key: String,
    pub deadline_ms: i64,
    pub sig: String,
    pub ts: i64,
    #[serde(default)]
    pub models: Vec<TaskModelCandidate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskAccepted {
    pub task_id: String,
    pub request_id: String,
    pub sandbox: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskStarted {
    pub task_id: String,
    pub request_id: String,
    pub ts: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TaskProgressBatch {
    pub items: Vec<TaskProgressItem>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TaskProgressItem {
    pub task_id: String,
    pub request_id: String,
    pub seq: u64,
    pub attempt: u32,
    pub kind: String,
    pub ts: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<Value>,
    pub snapshot: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ResultArtifact {
    pub role: String,
    pub path: String,
    pub digest: String,
    pub size: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TaskFinished {
    pub task_id: String,
    pub request_id: String,
    pub envelope_id: String,
    pub terminal_line: Option<String>,
    pub exit_code: i32,
    pub result_head: String,
    pub meta: Option<Value>,
    pub session_digest: String,
    pub elapsed_ms: u64,
    pub artifacts: Vec<ResultArtifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<WorkspaceFinished>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TaskCancelled {
    pub task_id: String,
    pub request_id: String,
    pub partial_artifacts: Vec<ResultArtifact>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskAck {
    pub task_id: String,
    pub request_id: String,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskCancel {
    pub task_id: String,
    pub request_id: String,
    pub reason: String,
    pub sig: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct UploadGrant {
    pub task_id: String,
    pub request_id: String,
    pub artifacts: Vec<UploadArtifactGrant>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UploadArtifactGrant {
    pub role: String,
    pub url: String,
    pub token: String,
    pub expires_at: i64,
    pub digest: String,
}

impl std::fmt::Debug for UploadArtifactGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UploadArtifactGrant")
            .field("role", &self.role)
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .field("digest", &self.digest)
            .finish()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ArtifactUploaded {
    pub task_id: String,
    pub role: String,
    pub digest: String,
    pub status: String,
}

pub const MIN_SCALE_SLOTS: u64 = 1;
pub const MAX_SCALE_SLOTS: u64 = 64;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LoadUpdate {
    pub node_id: String,
    pub cpu_percent: u64,
    pub memory_percent: u64,
    pub memory_used_bytes: u64,
    pub memory_total_bytes: u64,
    pub ts: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ScaleCommand {
    pub command_id: String,
    pub backend_id: String,
    pub revision: u64,
    pub target_slots: u64,
    pub max_slots: u64,
    pub reason: String,
    pub sig: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ScaleAck {
    pub command_id: String,
    pub backend_id: String,
    pub revision: u64,
    pub status: String,
    pub target_slots: u64,
    pub max_slots: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Signed offer for a communicator self-update. `token` is a bearer
/// capability and must never be logged, persisted, or included in snapshots.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UpdateOffer {
    pub offer_id: String,
    pub version: String,
    pub target: String,
    pub artifact_id: String,
    pub url: String,
    pub token: String,
    pub digest: String,
    pub size: u64,
    pub expires_at: i64,
    pub sig: String,
}

impl std::fmt::Debug for UpdateOffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpdateOffer")
            .field("offer_id", &self.offer_id)
            .field("version", &self.version)
            .field("target", &self.target)
            .field("artifact_id", &self.artifact_id)
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .field("digest", &self.digest)
            .field("size", &self.size)
            .field("expires_at", &self.expires_at)
            .field("sig", &self.sig)
            .finish()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UpdateWithdraw {
    pub version: String,
    pub artifact_id: String,
    pub reason: String,
    pub sig: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UpdateStatus {
    pub offer_id: String,
    pub version: String,
    pub target: String,
    pub state: String,
    pub reason: String,
    pub bytes_downloaded: u64,
}

pub const UPDATE_STATES: &[&str] = &[
    "downloading",
    "staged",
    "draining",
    "restarting",
    "failed",
    "applied",
    "idle",
];

pub fn valid_update_state(state: &str) -> bool {
    UPDATE_STATES.contains(&state)
}

/// Stable machine-readable reason codes used by update.status. Empty means
/// no error/detail for the current state.
pub const UPDATE_REASONS: &[&str] = &[
    "",
    "auth_expired",
    "integrity_mismatch",
    "install_dir_not_writable",
    "apply_failed",
    "version_mismatch",
    "staging_failed",
    "precheck_failed",
    "withdrawn",
    "version_deleted",
    "superseded",
    "download_retry",
];

pub fn valid_update_reason(reason: &str) -> bool {
    UPDATE_REASONS.contains(&reason)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_grant_tokens_and_credentials() {
        let grant = ArtifactGrant {
            role: "rungvx".into(),
            name: "rungvx.exe".into(),
            url: "https://example/x".into(),
            token: "top-secret-token".into(),
            expires_at: 1,
            digest: "sha256:x".into(),
            size: 1,
        };
        assert!(!format!("{grant:?}").contains("top-secret-token"));
        let credential = ModelCredential {
            api_key_env: "K".into(),
            value: "model-secret".into(),
            expires_at: 1,
        };
        assert!(!format!("{credential:?}").contains("model-secret"));
        let offer = UpdateOffer {
            offer_id: "up_1".into(),
            version: "0.2.0".into(),
            target: "windows-x86_64".into(),
            artifact_id: "art_1".into(),
            url: "https://example/comm".into(),
            token: "offer-secret-token".into(),
            digest: "sha256:00".into(),
            size: 10,
            expires_at: 20,
            sig: "sig".into(),
        };
        assert!(!format!("{offer:?}").contains("offer-secret-token"));
    }

    #[test]
    fn hello_requires_version_and_target() {
        let value = serde_json::json!({
            "v": 1, "node_id": "n_1", "caps": ["update"], "client_nonce": "n",
            "version": "0.2.0", "target": "linux-x86_64"
        });
        let hello: Hello = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(hello.version, "0.2.0");
        assert_eq!(hello.target, "linux-x86_64");
        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove("version");
        assert!(serde_json::from_value::<Hello>(missing).is_err());
        let mut missing_target = value;
        missing_target.as_object_mut().unwrap().remove("target");
        assert!(serde_json::from_value::<Hello>(missing_target).is_err());
    }

    #[test]
    fn update_frames_round_trip_strictly() {
        let offer = UpdateOffer {
            offer_id: "up_1".into(),
            version: "0.2.0".into(),
            target: "windows-x86_64".into(),
            artifact_id: "art_1".into(),
            url: "https://example/comm".into(),
            token: "tok".into(),
            digest: format!("sha256:{}", "a".repeat(64)),
            size: 10,
            expires_at: 20,
            sig: "sig".into(),
        };
        let value = serde_json::to_value(&offer).unwrap();
        assert_eq!(
            serde_json::from_value::<UpdateOffer>(value.clone()).unwrap(),
            offer
        );
        let mut extra = value;
        extra["extra"] = serde_json::json!(true);
        assert!(serde_json::from_value::<UpdateOffer>(extra).is_err());
        let withdraw = UpdateWithdraw {
            version: "0.2.0".into(),
            artifact_id: "art_1".into(),
            reason: "version_deleted".into(),
            sig: "sig".into(),
        };
        let value = serde_json::to_value(&withdraw).unwrap();
        assert_eq!(
            serde_json::from_value::<UpdateWithdraw>(value).unwrap(),
            withdraw
        );
        let status = UpdateStatus {
            offer_id: "up_1".into(),
            version: "0.2.0".into(),
            target: "windows-x86_64".into(),
            state: "downloading".into(),
            reason: "".into(),
            bytes_downloaded: 512,
        };
        let value = serde_json::to_value(&status).unwrap();
        assert_eq!(
            serde_json::from_value::<UpdateStatus>(value).unwrap(),
            status
        );
        assert!(valid_update_state("staged"));
        assert!(valid_update_reason("integrity_mismatch"));
    }

    #[test]
    fn hello_ack_round_trips() {
        let ack = HelloAck {
            session_id: "s".into(),
            conn_id: "c".into(),
            scheduler_pub: "00".into(),
            task_pub: "11".into(),
            model: Value::Null,
            backend_policy: Value::Null,
            server_ts: 12,
        };
        let value = serde_json::to_value(&ack).unwrap();
        assert_eq!(serde_json::from_value::<HelloAck>(value).unwrap(), ack);
    }

    #[test]
    fn task_assign_models_default_missing_and_round_trip() {
        let legacy = serde_json::json!({
            "task_id": "t", "request_id": "r", "backend_id": "b", "revision": 1,
            "conn_id": "c", "envelope": "e", "gateway_key": "g",
            "deadline_ms": 10, "sig": "s", "ts": 1
        });
        let parsed: TaskAssign = serde_json::from_value(legacy.clone()).unwrap();
        assert!(parsed.models.is_empty());
        assert_eq!(parsed.max_turns, None);
        let legacy_encoded = serde_json::to_value(&parsed).unwrap();
        assert!(
            !legacy_encoded
                .as_object()
                .unwrap()
                .contains_key("max_turns")
        );

        let mut with_models = legacy.clone();
        with_models["models"] = serde_json::json!([
            {"model_id": 13, "provider_id": 2, "api_base": "https://a/v1", "model": "m1", "provider": "openai-responses", "api_key_env": "K1"},
            {"model_id": 12, "provider_id": 3, "api_base": "https://b/v1", "model": "m2", "provider": "anthropic", "api_key_env": "K2"}
        ]);
        with_models["max_turns"] = serde_json::json!(200);
        let parsed: TaskAssign = serde_json::from_value(with_models.clone()).unwrap();
        assert_eq!(parsed.models.len(), 2);
        assert_eq!(parsed.models[0].api_base, "https://a/v1");
        assert_eq!(parsed.models[1].model_id, 12);
        assert_eq!(parsed.max_turns, Some(200));
        let encoded = serde_json::to_value(&parsed).unwrap();
        let again: TaskAssign = serde_json::from_value(encoded).unwrap();
        assert_eq!(again, parsed);
        for bad in [
            serde_json::json!("7"),
            serde_json::json!(7.5),
            serde_json::json!(true),
        ] {
            let mut invalid = with_models.clone();
            invalid["max_turns"] = bad.clone();
            assert!(serde_json::from_value::<TaskAssign>(invalid).is_err());
        }
    }

    #[test]
    fn load_update_round_trips_and_rejects_unknown_fields() {
        let update = LoadUpdate {
            node_id: "n_1".into(),
            cpu_percent: 35,
            memory_percent: 62,
            memory_used_bytes: 1063,
            memory_total_bytes: 1718,
            ts: 1_765_000_000_000,
        };
        let value = serde_json::to_value(&update).unwrap();
        assert_eq!(
            serde_json::from_value::<LoadUpdate>(value.clone()).unwrap(),
            update
        );
        let mut extra = value;
        extra["extra"] = serde_json::json!(1);
        assert!(serde_json::from_value::<LoadUpdate>(extra).is_err());
    }

    #[test]
    fn scale_command_and_ack_round_trip_with_strict_fields() {
        let command = ScaleCommand {
            command_id: "sc_0123456789abcdef01234567".into(),
            backend_id: "gvx-win-amd64".into(),
            revision: 37,
            target_slots: 3,
            max_slots: 6,
            reason: "auto:load_low".into(),
            sig: "00".repeat(64),
        };
        let value = serde_json::to_value(&command).unwrap();
        assert_eq!(
            serde_json::from_value::<ScaleCommand>(value.clone()).unwrap(),
            command
        );
        let mut extra = value;
        extra["extra"] = serde_json::json!(true);
        assert!(serde_json::from_value::<ScaleCommand>(extra).is_err());

        let ack = ScaleAck {
            command_id: command.command_id.clone(),
            backend_id: command.backend_id.clone(),
            revision: 37,
            status: "applied".into(),
            target_slots: 3,
            max_slots: 6,
            reason: None,
        };
        let value = serde_json::to_value(&ack).unwrap();
        assert!(value.get("reason").is_none());
        assert_eq!(serde_json::from_value::<ScaleAck>(value).unwrap(), ack);
        let rejected: ScaleAck = serde_json::from_value(serde_json::json!({
            "command_id": command.command_id, "backend_id": command.backend_id,
            "revision": 37, "status": "rejected", "target_slots": 3, "max_slots": 6,
            "reason": "scale_limit_exceeded"
        }))
        .unwrap();
        assert_eq!(rejected.reason.as_deref(), Some("scale_limit_exceeded"));
        assert_eq!((MIN_SCALE_SLOTS, MAX_SCALE_SLOTS), (1, 64));
    }

    #[test]
    fn task_progress_batch_and_finished_progress_round_trip() {
        let batch = TaskProgressBatch {
            items: vec![TaskProgressItem {
                task_id: "t_1".into(),
                request_id: "r_1".into(),
                seq: 7,
                attempt: 0,
                kind: "snapshot".into(),
                ts: 1_765_000_000_000,
                turn: Some(serde_json::json!(2)),
                snapshot: serde_json::json!({"v": 1, "kind": "snapshot", "status": "running"}),
            }],
        };
        let value = serde_json::to_value(&batch).unwrap();
        assert_eq!(value["items"][0]["seq"], 7);
        assert_eq!(value["items"][0]["snapshot"]["status"], "running");
        assert_eq!(
            serde_json::from_value::<TaskProgressBatch>(value.clone()).unwrap(),
            batch
        );
        let mut extra = value;
        extra["extra"] = serde_json::json!(true);
        assert!(serde_json::from_value::<TaskProgressBatch>(extra).is_err());

        let mut finished = TaskFinished {
            task_id: "t_1".into(),
            request_id: "r_1".into(),
            envelope_id: "t_1".into(),
            terminal_line: None,
            exit_code: 0,
            result_head: "ok".into(),
            meta: None,
            session_digest: "d".into(),
            elapsed_ms: 5,
            artifacts: Vec::new(),
            progress: Some(serde_json::json!({"v": 1, "kind": "final", "status": "done"})),
            workspace: None,
        };
        let value = serde_json::to_value(&finished).unwrap();
        assert_eq!(value["progress"]["kind"], "final");
        assert_eq!(
            serde_json::from_value::<TaskFinished>(value).unwrap(),
            finished
        );

        finished.progress = None;
        let value = serde_json::to_value(&finished).unwrap();
        assert!(value.get("progress").is_none());
        let decoded: TaskFinished = serde_json::from_value(value).unwrap();
        assert_eq!(decoded, finished);
    }
}
