use crate::storage::{RuntimePaths, atomic_write_json, read_json};
use fh_protocol::frame::{Frame, FrameKind};
use std::collections::BTreeMap;
use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Durable reliable-frame store. A frame is written before first send and is
/// removed only after the matching task ack/reject.
#[derive(Debug)]
pub struct Outbox {
    paths: RuntimePaths,
    pending: BTreeMap<String, Frame>,
}

impl Outbox {
    pub fn open(paths: &RuntimePaths) -> Result<Self, String> {
        let dir = paths.unacked_dir();
        fs::create_dir_all(&dir).map_err(|e| format!("create outbox: {e}"))?;
        let mut pending = BTreeMap::new();
        for entry in fs::read_dir(&dir)
            .map_err(|e| format!("read outbox: {e}"))?
            .flatten()
        {
            if entry.path().extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            let frame: Frame = read_json(&entry.path())?
                .ok_or_else(|| format!("outbox file vanished: {}", entry.path().display()))?;
            if frame.frame_kind().is_none() {
                continue;
            }
            pending.insert(frame.mid.clone(), frame);
        }
        Ok(Self {
            paths: paths.clone(),
            pending,
        })
    }

    pub fn put(&mut self, frame: Frame) -> Result<(), String> {
        let file = self.paths.unacked_dir().join(format!("{}.json", frame.mid));
        atomic_write_json(&file, &frame)?;
        self.pending.insert(frame.mid.clone(), frame);
        Ok(())
    }

    pub fn ack(&mut self, mid: &str) -> Result<bool, String> {
        let Some(_) = self.pending.remove(mid) else {
            return Ok(false);
        };
        let file = self.paths.unacked_dir().join(format!("{mid}.json"));
        match fs::remove_file(&file) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
            Err(error) => Err(format!("remove outbox entry: {error}")),
        }
    }

    pub fn pending(&self) -> Vec<&Frame> {
        self.pending.values().collect()
    }

    pub fn len(&self) -> usize {
        self.pending.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn original(&self, mid: &str) -> Option<&Frame> {
        self.pending.get(mid)
    }
}

/// Apply the retransmission bit while preserving mid, original ts and body.
pub fn resent(mut frame: Frame) -> Frame {
    frame.resent = Some(true);
    frame
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct FencesFile {
    schema: u32,
    #[serde(default)]
    requests: BTreeMap<String, i64>,
}

/// Local fast-path fence mirror. The scheduler ledger remains authoritative.
#[derive(Debug)]
pub struct RequestFence {
    paths: RuntimePaths,
    requests: BTreeMap<String, i64>,
}

pub const REQUEST_FENCE_MS: i64 = 24 * 60 * 60 * 1000;

impl RequestFence {
    pub fn open(paths: &RuntimePaths) -> Result<Self, String> {
        let file = paths.ledger_dir().join("fenced-request-ids.json");
        let requests = read_json::<FencesFile>(&file)?
            .filter(|value| value.schema == 1)
            .map(|value| value.requests)
            .unwrap_or_default();
        Ok(Self {
            paths: paths.clone(),
            requests,
        })
    }

    pub fn is_fenced(&self, request_id: &str, now_ms: i64) -> bool {
        self.requests
            .get(request_id)
            .is_some_and(|until| *until > now_ms)
    }

    pub fn fence(&mut self, request_id: &str, now_ms: i64) -> Result<(), String> {
        self.requests.insert(
            request_id.to_owned(),
            now_ms.saturating_add(REQUEST_FENCE_MS),
        );
        self.purge(now_ms);
        self.save()
    }

    pub fn purge(&mut self, now_ms: i64) {
        self.requests.retain(|_, until| *until > now_ms);
    }

    fn save(&self) -> Result<(), String> {
        let file = self.paths.ledger_dir().join("fenced-request-ids.json");
        atomic_write_json(
            &file,
            &FencesFile {
                schema: 1,
                requests: self.requests.clone(),
            },
        )
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct ProcessedEntry {
    body_hash: String,
    #[serde(default)]
    response: Option<Frame>,
    processed_at_ms: i64,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct ProcessedFile {
    schema: u32,
    #[serde(default)]
    sessions: BTreeMap<String, BTreeMap<String, ProcessedEntry>>,
}

/// Durable deduplication memory for inbound state-changing messages. Entries
/// are scoped to the scheduler WebSocket session from hello_ack so a reconnect
/// can reuse mids from a fresh sequence without colliding with old history.
/// Only result bodies suitable for resending are stored; no secrets are
/// accepted for frames of this class.
#[derive(Debug)]
pub struct ProcessedInbound {
    paths: RuntimePaths,
    session_id: String,
    sessions: BTreeMap<String, BTreeMap<String, ProcessedEntry>>,
}

impl ProcessedInbound {
    pub fn open(paths: &RuntimePaths) -> Result<Self, String> {
        let file = paths.ledger_dir().join("processed-inbound.json");
        let sessions = read_json::<ProcessedFile>(&file)?
            .filter(|value| value.schema == 2)
            .map(|value| value.sessions)
            .unwrap_or_default();
        Ok(Self {
            paths: paths.clone(),
            session_id: String::new(),
            sessions,
        })
    }

    /// Scope deduplication to a scheduler WebSocket session. Records from
    /// previous sessions are dropped because their mids no longer identify the
    /// same frames once the scheduler restarts its sequence.
    pub fn set_session(&mut self, session_id: &str) -> Result<(), String> {
        if self.session_id == session_id {
            return Ok(());
        }
        self.session_id = session_id.to_owned();
        let had_other_sessions = self.sessions.keys().any(|id| id != &self.session_id);
        self.sessions.retain(|id, _| id == &self.session_id);
        if had_other_sessions {
            self.save()?;
        }
        Ok(())
    }

    fn current(&self) -> Option<&BTreeMap<String, ProcessedEntry>> {
        self.sessions.get(&self.session_id)
    }

    pub fn response(&self, mid: &str) -> Option<Frame> {
        self.current()
            .and_then(|entries| entries.get(mid))
            .and_then(|entry| entry.response.clone())
    }

    pub fn seen(&self, mid: &str, body_hash: &str) -> bool {
        self.current()
            .and_then(|entries| entries.get(mid))
            .is_some_and(|entry| entry.body_hash == body_hash)
    }

    pub fn has_mid(&self, mid: &str) -> bool {
        self.current()
            .is_some_and(|entries| entries.contains_key(mid))
    }

    pub fn remember(
        &mut self,
        mid: &str,
        body_hash: &str,
        response: Option<Frame>,
        now_ms: i64,
    ) -> Result<(), String> {
        self.sessions
            .entry(self.session_id.clone())
            .or_default()
            .insert(
                mid.to_owned(),
                ProcessedEntry {
                    body_hash: body_hash.to_owned(),
                    response,
                    processed_at_ms: now_ms,
                },
            );
        self.save()
    }

    fn save(&self) -> Result<(), String> {
        let file = self.paths.ledger_dir().join("processed-inbound.json");
        atomic_write_json(
            &file,
            &ProcessedFile {
                schema: 2,
                sessions: self.sessions.clone(),
            },
        )
    }
}

pub fn body_hash(kind: &FrameKind, body: &serde_json::Value) -> String {
    let canonical = fh_protocol::canonical_json(body).unwrap_or_else(|_| body.to_string());
    fh_protocol::sign::sha256_hex(format!("{}|{}", kind.as_str(), canonical).as_bytes())
}

pub fn now_ms_for_tests() -> i64 {
    now_ms()
}

#[cfg(test)]
mod tests {
    use super::*;
    use fh_protocol::frame::fresh_mid;
    use serde_json::json;

    fn frame(kind: FrameKind, ts: i64) -> Frame {
        Frame::new(kind, fresh_mid(), ts, None, json!({"task_id": "t"}))
    }

    #[test]
    fn outbox_survives_restart_and_resend_preserves_mid_ts_body() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let original = frame(FrameKind::TaskFinished, 123);
        let mid = original.mid.clone();
        {
            let mut boxed = Outbox::open(&paths).unwrap();
            boxed.put(original.clone()).unwrap();
        }
        let mut reopened = Outbox::open(&paths).unwrap();
        assert_eq!(reopened.len(), 1);
        let wire = resent(reopened.original(&mid).unwrap().clone());
        assert_eq!(wire.mid, original.mid);
        assert_eq!(wire.ts, original.ts);
        assert_eq!(wire.body, original.body);
        assert_eq!(wire.resent, Some(true));
        assert!(reopened.ack(&mid).unwrap());
        assert!(Outbox::open(&paths).unwrap().is_empty());
    }

    #[test]
    fn fences_expire_after_24_hours() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut fence = RequestFence::open(&paths).unwrap();
        fence.fence("r1", 1000).unwrap();
        assert!(fence.is_fenced("r1", 2000));
        assert!(!fence.is_fenced("r1", 1000 + REQUEST_FENCE_MS + 1));
    }

    #[test]
    fn processed_mid_returns_same_response_and_rejects_different_body() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut processed = ProcessedInbound::open(&paths).unwrap();
        let reply = Frame::new(
            FrameKind::BackendRemoveAck,
            "m_2".into(),
            10,
            Some("m_1".into()),
            json!({"state": "scheduled"}),
        );
        processed
            .remember("m_1", "hash-a", Some(reply), 10)
            .unwrap();
        let reopened = ProcessedInbound::open(&paths).unwrap();
        assert!(reopened.seen("m_1", "hash-a"));
        assert!(!reopened.seen("m_1", "hash-b"));
        assert_eq!(reopened.response("m_1").unwrap().body["state"], "scheduled");
    }

    #[test]
    fn processed_inbound_isolates_mid_dedup_by_websocket_session() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut processed = ProcessedInbound::open(&paths).unwrap();
        processed.set_session("session-1").unwrap();
        let reply = Frame::new(
            FrameKind::LeaseRenewAck,
            "m_reply_1".into(),
            10,
            None,
            json!({"expires_at": 100}),
        );
        processed
            .remember("m_n_1", "hash-a", Some(reply), 10)
            .unwrap();
        assert!(processed.seen("m_n_1", "hash-a"));
        assert!(!processed.seen("m_n_1", "hash-b"));
        assert!(processed.has_mid("m_n_1"));
        assert_eq!(processed.response("m_n_1").unwrap().body["expires_at"], 100);

        // Reopening within the same session keeps durable deduplication.
        let mut reopened = ProcessedInbound::open(&paths).unwrap();
        reopened.set_session("session-1").unwrap();
        assert!(reopened.seen("m_n_1", "hash-a"));
        assert!(!reopened.seen("m_n_1", "hash-b"));

        // A new scheduler session may reuse the mid with a different body.
        reopened.set_session("session-2").unwrap();
        assert!(!reopened.has_mid("m_n_1"));
        assert!(reopened.response("m_n_1").is_none());
        reopened.remember("m_n_1", "hash-b", None, 20).unwrap();
        assert!(reopened.seen("m_n_1", "hash-b"));
        assert!(!reopened.seen("m_n_1", "hash-a"));

        let file = paths.ledger_dir().join("processed-inbound.json");
        let raw: serde_json::Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
        assert_eq!(raw["schema"], 2);
        assert!(raw["sessions"].get("session-1").is_none());
        assert_eq!(raw["sessions"]["session-2"]["m_n_1"]["body_hash"], "hash-b");
    }
}
