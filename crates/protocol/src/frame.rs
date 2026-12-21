use crate::error::{ProtocolError, RejectCode};
use getrandom;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const VERSION: u32 = 1;
pub const MAX_FRAME_BYTES: usize = 1024 * 1024;
pub const MAX_INLINE_ARTIFACT_BYTES: usize = 64 * 1024;
pub const FRESHNESS_WINDOW_MS: i64 = 120_000;
pub const MAX_ID_BYTES: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameKind {
    Hello,
    HelloAck,
    TrustPin,
    ModelProfile,
    ModelCredential,
    BackendOffer,
    DownloadGrant,
    DownloadRenew,
    DownloadRenewAck,
    BackendAccept,
    BackendReject,
    BackendChunk,
    BackendChunkAck,
    BackendCommit,
    BackendCommitAck,
    BackendActivate,
    BackendActivateAck,
    BackendRetire,
    BackendRetireAck,
    BackendRemovePrepare,
    BackendRemovePlan,
    BackendRemoveCommit,
    BackendRemoveCancel,
    BackendRemoveAck,
    BackendStatus,
    LeaseRenew,
    LeaseRenewAck,
    WorkspaceGrant,
    WorkspaceReady,
    TaskCredential,
    TaskAssign,
    TaskAccepted,
    TaskStarted,
    TaskProgress,
    TaskFinished,
    TaskCancelled,
    TaskAck,
    TaskReject,
    TaskCancel,
    CapacityUpdate,
    UploadGrant,
    ArtifactUploaded,
    LoadUpdate,
    ScaleCommand,
    ScaleAck,
    UpdateOffer,
    UpdateWithdraw,
    UpdateStatus,
}

impl FrameKind {
    pub const ALL: &'static [Self] = &[
        Self::Hello,
        Self::HelloAck,
        Self::TrustPin,
        Self::ModelProfile,
        Self::ModelCredential,
        Self::BackendOffer,
        Self::DownloadGrant,
        Self::DownloadRenew,
        Self::DownloadRenewAck,
        Self::BackendAccept,
        Self::BackendReject,
        Self::BackendChunk,
        Self::BackendChunkAck,
        Self::BackendCommit,
        Self::BackendCommitAck,
        Self::BackendActivate,
        Self::BackendActivateAck,
        Self::BackendRetire,
        Self::BackendRetireAck,
        Self::BackendRemovePrepare,
        Self::BackendRemovePlan,
        Self::BackendRemoveCommit,
        Self::BackendRemoveCancel,
        Self::BackendRemoveAck,
        Self::BackendStatus,
        Self::LeaseRenew,
        Self::LeaseRenewAck,
        Self::WorkspaceGrant,
        Self::WorkspaceReady,
        Self::TaskCredential,
        Self::TaskAssign,
        Self::TaskAccepted,
        Self::TaskStarted,
        Self::TaskProgress,
        Self::TaskFinished,
        Self::TaskCancelled,
        Self::TaskAck,
        Self::TaskReject,
        Self::TaskCancel,
        Self::CapacityUpdate,
        Self::UploadGrant,
        Self::ArtifactUploaded,
        Self::LoadUpdate,
        Self::ScaleCommand,
        Self::ScaleAck,
        Self::UpdateOffer,
        Self::UpdateWithdraw,
        Self::UpdateStatus,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hello => "hello",
            Self::HelloAck => "hello_ack",
            Self::TrustPin => "trust.pin",
            Self::ModelProfile => "model.profile",
            Self::ModelCredential => "model.credential",
            Self::BackendOffer => "backend.offer",
            Self::DownloadGrant => "download.grant",
            Self::DownloadRenew => "download.renew",
            Self::DownloadRenewAck => "download.renew_ack",
            Self::BackendAccept => "backend.accept",
            Self::BackendReject => "backend.reject",
            Self::BackendChunk => "backend.chunk",
            Self::BackendChunkAck => "backend.chunk_ack",
            Self::BackendCommit => "backend.commit",
            Self::BackendCommitAck => "backend.commit_ack",
            Self::BackendActivate => "backend.activate",
            Self::BackendActivateAck => "backend.activate_ack",
            Self::BackendRetire => "backend.retire",
            Self::BackendRetireAck => "backend.retire_ack",
            Self::BackendRemovePrepare => "backend.remove.prepare",
            Self::BackendRemovePlan => "backend.remove.plan",
            Self::BackendRemoveCommit => "backend.remove.commit",
            Self::BackendRemoveCancel => "backend.remove.cancel",
            Self::BackendRemoveAck => "backend.remove_ack",
            Self::BackendStatus => "backend.status",
            Self::LeaseRenew => "lease.renew",
            Self::LeaseRenewAck => "lease.renew_ack",
            Self::WorkspaceGrant => "workspace.grant",
            Self::WorkspaceReady => "workspace.ready",
            Self::TaskCredential => "task.credential",
            Self::TaskAssign => "task.assign",
            Self::TaskAccepted => "task.accepted",
            Self::TaskStarted => "task.started",
            Self::TaskProgress => "task.progress",
            Self::TaskFinished => "task.finished",
            Self::TaskCancelled => "task.cancelled",
            Self::TaskAck => "task.ack",
            Self::TaskReject => "task.reject",
            Self::TaskCancel => "task.cancel",
            Self::CapacityUpdate => "capacity.update",
            Self::UploadGrant => "upload.grant",
            Self::ArtifactUploaded => "artifact.uploaded",
            Self::LoadUpdate => "load.update",
            Self::ScaleCommand => "scale.command",
            Self::ScaleAck => "scale.ack",
            Self::UpdateOffer => "update.offer",
            Self::UpdateWithdraw => "update.withdraw",
            Self::UpdateStatus => "update.status",
        }
    }

    pub fn from_str(value: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|kind| kind.as_str() == value)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frame {
    pub v: u32,
    #[serde(rename = "type")]
    pub kind: String,
    pub mid: String,
    pub ts: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resent: Option<bool>,
    #[serde(default)]
    pub ack: Option<String>,
    pub body: Value,
}

impl Frame {
    pub fn new(kind: FrameKind, mid: String, ts: i64, ack: Option<String>, body: Value) -> Self {
        Self {
            v: VERSION,
            kind: kind.as_str().to_owned(),
            mid,
            ts,
            resent: None,
            ack,
            body,
        }
    }

    pub fn frame_kind(&self) -> Option<FrameKind> {
        FrameKind::from_str(&self.kind)
    }

    pub fn encode(&self) -> Result<Vec<u8>, ProtocolError> {
        validate_id(&self.mid, "mid")?;
        if let Some(ack) = &self.ack {
            validate_id(ack, "ack")?;
        }
        if !self.body.is_object() {
            return Err(ProtocolError::new(
                RejectCode::MissingField,
                "body must be a JSON object",
            ));
        }
        let bytes = serde_json::to_vec(self)
            .map_err(|error| ProtocolError::new(RejectCode::BadJson, error.to_string()))?;
        if bytes.len() > MAX_FRAME_BYTES {
            return Err(ProtocolError::new(
                RejectCode::BadJson,
                "frame exceeds size limit",
            ));
        }
        Ok(bytes)
    }
}

/// Parse and validate syntax and field constraints. Freshness is separate so
/// the caller can deduplicate retransmissions before deciding.
pub fn parse_frame(raw: &[u8]) -> Result<Frame, ProtocolError> {
    if raw.len() > MAX_FRAME_BYTES {
        return Err(ProtocolError::new(
            RejectCode::BadJson,
            "frame exceeds size limit",
        ));
    }
    if raw.contains(&b'\n') || raw.contains(&b'\r') {
        return Err(ProtocolError::new(
            RejectCode::BadJson,
            "a frame must be a single JSON line",
        ));
    }
    let text = std::str::from_utf8(raw)
        .map_err(|_| ProtocolError::new(RejectCode::BadJson, "frame is not UTF-8"))?;
    let value: Value = serde_json::from_str(text)
        .map_err(|error| ProtocolError::new(RejectCode::BadJson, error.to_string()))?;
    let object = value
        .as_object()
        .ok_or_else(|| ProtocolError::new(RejectCode::BadJson, "frame must be an object"))?;
    let version = object
        .get("v")
        .ok_or_else(|| ProtocolError::new(RejectCode::MissingField, "missing v"))?
        .as_u64()
        .ok_or_else(|| ProtocolError::new(RejectCode::BadJson, "v must be an integer"))?;
    if version != VERSION as u64 {
        return Err(ProtocolError::new(
            RejectCode::UnsupportedVersion,
            format!("version {version} is not supported"),
        ));
    }
    let kind = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| ProtocolError::new(RejectCode::MissingField, "missing type"))?;
    let kind = FrameKind::from_str(kind)
        .ok_or_else(|| ProtocolError::new(RejectCode::UnsupportedType, "unknown frame type"))?;
    let frame: Frame = serde_json::from_value(value).map_err(|error| {
        let code = if error.to_string().contains("missing field") {
            RejectCode::MissingField
        } else {
            RejectCode::BadJson
        };
        ProtocolError::new(code, error.to_string())
    })?;
    validate_id(&frame.mid, "mid")?;
    if let Some(ack) = &frame.ack {
        validate_id(ack, "ack")?;
    }
    if !frame.body.is_object() {
        return Err(ProtocolError::new(
            RejectCode::MissingField,
            "body must be an object",
        ));
    }
    if frame.kind != kind.as_str() {
        return Err(ProtocolError::new(
            RejectCode::BadJson,
            "type changed during decoding",
        ));
    }
    Ok(frame)
}

pub fn validate_freshness(frame: &Frame, now_ms: i64) -> Result<(), ProtocolError> {
    if frame.ts < 0 {
        return Err(ProtocolError::new(RejectCode::BadTimestamp, "negative ts"));
    }
    if frame.resent == Some(true) {
        return Ok(());
    }
    if now_ms.abs_diff(frame.ts) > FRESHNESS_WINDOW_MS as u64 {
        return Err(ProtocolError::new(
            RejectCode::StaleTimestamp,
            "frame timestamp is outside the freshness window",
        ));
    }
    Ok(())
}

fn validate_id(value: &str, field: &str) -> Result<(), ProtocolError> {
    if value.is_empty() || value.len() > MAX_ID_BYTES {
        return Err(ProtocolError::new(
            RejectCode::MissingField,
            format!("{field} has invalid length"),
        ));
    }
    if !value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(ProtocolError::new(
            RejectCode::BadJson,
            format!("{field} contains invalid characters"),
        ));
    }
    Ok(())
}

pub fn fresh_mid() -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("operating system CSPRNG");
    format!("m_{}", hex::encode(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn encoded(kind: FrameKind, ts: i64) -> Vec<u8> {
        Frame::new(kind, fresh_mid(), ts, None, json!({}))
            .encode()
            .unwrap()
    }

    #[test]
    fn parses_a_single_line_frame() {
        let raw = encoded(FrameKind::Hello, 1000);
        let frame = parse_frame(&raw).unwrap();
        assert_eq!(frame.frame_kind(), Some(FrameKind::Hello));
        assert_eq!(frame.v, 1);
    }

    #[test]
    fn rejects_multiline_binary_and_oversized_frames() {
        let mut raw = encoded(FrameKind::Hello, 1000);
        raw.extend_from_slice(b"\n");
        assert_eq!(parse_frame(&raw).unwrap_err().code, RejectCode::BadJson);
        let too_big = vec![b' '; MAX_FRAME_BYTES + 1];
        assert_eq!(parse_frame(&too_big).unwrap_err().code, RejectCode::BadJson);
    }

    #[test]
    fn distinguishes_version_type_and_fields() {
        let mut frame = Frame::new(FrameKind::Hello, "m_1".into(), 1000, None, json!({}));
        frame.v = 2;
        let error = parse_frame(&serde_json::to_vec(&frame).unwrap()).unwrap_err();
        assert_eq!(error.code, RejectCode::UnsupportedVersion);
        let raw = br#"{"v":1,"type":"no.such","mid":"m_1","ts":1,"ack":null,"body":{}}"#;
        assert_eq!(
            parse_frame(raw).unwrap_err().code,
            RejectCode::UnsupportedType
        );
        let raw = br#"{"v":1,"type":"hello","mid":"bad id","ts":1,"ack":null,"body":{}}"#;
        assert_eq!(parse_frame(raw).unwrap_err().code, RejectCode::BadJson);
    }

    #[test]
    fn resent_frames_bypass_freshness_only() {
        let frame = Frame {
            resent: Some(true),
            ..Frame::new(FrameKind::TaskFinished, "m_1".into(), 1, None, json!({}))
        };
        validate_freshness(&frame, 10_000_000).unwrap();
        let fresh = Frame::new(FrameKind::Hello, "m_2".into(), 1, None, json!({}));
        assert_eq!(
            validate_freshness(&fresh, 10_000_000).unwrap_err().code,
            RejectCode::StaleTimestamp
        );
    }

    #[test]
    fn generated_mid_is_valid_and_unique() {
        let a = fresh_mid();
        let b = fresh_mid();
        assert_ne!(a, b);
        validate_id(&a, "mid").unwrap();
    }
}
