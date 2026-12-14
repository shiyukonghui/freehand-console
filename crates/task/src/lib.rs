//! FHSP v1 scheduler side: envelope signing, persistent ledger, terminal
//! record parsing and four-way cross-checks.

use ed25519_dalek::{Signer, SigningKey, Verifier, VerifyingKey};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const VERSION: u32 = 1;
pub const DEFAULT_WINDOW_MS: i64 = 120_000;
const LOCK_FILE: &str = ".lock";
const LOCK_TIMEOUT: Duration = Duration::from_secs(5);
const LOCK_STALE_MS: i64 = 30_000;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Stable refusal codes from FHSP v1 section 9.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reject {
    UnsupportedVersion,
    UnsupportedKind,
    MissingField,
    BadTimestamp,
    StaleTimestamp,
    ReplayedNonce,
    DuplicateTask,
    BadSignature,
}

impl Reject {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnsupportedVersion => "unsupported_version",
            Self::UnsupportedKind => "unsupported_kind",
            Self::MissingField => "missing_field",
            Self::BadTimestamp => "bad_timestamp",
            Self::StaleTimestamp => "stale_timestamp",
            Self::ReplayedNonce => "replayed_nonce",
            Self::DuplicateTask => "duplicate_task",
            Self::BadSignature => "bad_signature",
        }
    }
}

/// A signed task sent via exec stdin (section 2).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskEnvelope {
    pub v: u32,
    pub kind: String,
    pub id: String,
    pub ts: i64,
    pub nonce: String,
    pub text: String,
    pub sig: String,
}

impl TaskEnvelope {
    /// Domain is byte-for-byte the MoonBit signed_text field order.
    pub fn signed_text(&self) -> String {
        format!("{}|{}|{}|{}", self.id, self.ts, self.nonce, self.text)
    }
    pub fn to_line(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
    pub fn verify(&self, key: &VerifyingKey) -> Result<(), Reject> {
        if self.v != VERSION {
            return Err(Reject::UnsupportedVersion);
        }
        if self.kind != "task" {
            return Err(Reject::UnsupportedKind);
        }
        let bytes = hex::decode(&self.sig).map_err(|_| Reject::BadSignature)?;
        let sig = ed25519_dalek::Signature::from_slice(&bytes).map_err(|_| Reject::BadSignature)?;
        key.verify(self.signed_text().as_bytes(), &sig)
            .map_err(|_| Reject::BadSignature)
    }
}

/// Ed25519 signer holding only the private half. Never enters a container.
pub struct TaskSigner {
    signing: SigningKey,
    verifying: VerifyingKey,
}

impl TaskSigner {
    pub fn from_seed(seed_hex: &str) -> Result<Self, String> {
        let bytes = hex::decode(seed_hex).map_err(|e| format!("bad seed hex: {e}"))?;
        let seed: [u8; 32] = bytes
            .try_into()
            .map_err(|_| "seed must be 32 bytes".to_owned())?;
        let signing = SigningKey::from_bytes(&seed);
        let verifying = signing.verifying_key();
        Ok(Self { signing, verifying })
    }
    pub fn public_key_hex(&self) -> String {
        hex::encode(self.verifying.to_bytes())
    }
    pub fn issue(&self, id: String, ts: i64, nonce: String, text: String) -> TaskEnvelope {
        let mut env = TaskEnvelope {
            v: VERSION,
            kind: "task".to_owned(),
            id,
            ts,
            nonce,
            text,
            sig: String::new(),
        };
        let sig = self.signing.sign(env.signed_text().as_bytes());
        env.sig = hex::encode(sig.to_bytes());
        env
    }
}

/// 128-bit CSPRNG nonce and a task id.
pub fn fresh_id_nonce() -> (String, String) {
    let mut id_bytes = [0u8; 8];
    let mut nonce_bytes = [0u8; 16];
    getrandom::fill(&mut id_bytes).expect("CSPRNG available");
    getrandom::fill(&mut nonce_bytes).expect("CSPRNG available");
    (
        format!("t_{}", hex::encode(id_bytes)),
        hex::encode(nonce_bytes),
    )
}

/// Fresh UUIDv4 request id for one exec attempt (FHSP v1 section 1).
pub fn fresh_request_id() -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("CSPRNG available");
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let h = hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

/// Append-only persistent ledger: authoritative replay/duplicate defence.
#[derive(Debug)]
pub struct Ledger {
    dir: PathBuf,
    window_ms: i64,
    seen: HashSet<String>,
    done: HashSet<String>,
}

/// Cross-process mutual exclusion for check-then-record. An exclusive
/// create of the lock file is atomic on local filesystems; a stale lock is
/// reclaimed so a crashed process cannot block the ledger forever.
struct LedgerLock {
    path: PathBuf,
}

impl LedgerLock {
    fn acquire(dir: &PathBuf) -> Result<Self, String> {
        let path = dir.join(LOCK_FILE);
        let deadline = Instant::now() + LOCK_TIMEOUT;
        loop {
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(mut file) => {
                    let _ = writeln!(file, "{}", now_ms());
                    let _ = file.sync_all();
                    return Ok(Self { path });
                }
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                    let stale = fs::read_to_string(&path)
                        .ok()
                        .and_then(|body| body.trim().parse::<i64>().ok())
                        .is_some_and(|stamp| stamp > 0 && now_ms() - stamp > LOCK_STALE_MS);
                    if stale {
                        let _ = fs::remove_file(&path);
                        continue;
                    }
                    if Instant::now() >= deadline {
                        return Err("ledger lock timeout".to_owned());
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => return Err(format!("ledger lock: {error}")),
            }
        }
    }
}

impl Drop for LedgerLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

impl Ledger {
    pub fn open(dir: PathBuf) -> Result<Self, String> {
        Self::open_with_window(dir, DEFAULT_WINDOW_MS)
    }

    pub fn open_with_window(dir: PathBuf, window_ms: i64) -> Result<Self, String> {
        fs::create_dir_all(&dir).map_err(|e| format!("ledger dir: {e}"))?;
        let mut ledger = Self {
            dir,
            window_ms,
            seen: HashSet::new(),
            done: HashSet::new(),
        };
        ledger.reload()?;
        ledger.compact()?;
        Ok(ledger)
    }

    /// Re-read both logs. Called under the lock so another process's writes
    /// become visible before a replay check.
    fn reload(&mut self) -> Result<(), String> {
        let mut seen = HashSet::new();
        let mut done = HashSet::new();
        let now = now_ms();
        for line in read_lines(&self.dir.join("seen.jsonl"))? {
            let row: SeenRow =
                serde_json::from_str(&line).map_err(|e| format!("parse seen.jsonl: {e}"))?;
            if row.ts == 0 || now - row.ts <= self.window_ms {
                seen.insert(row.key);
            }
        }
        for line in read_lines(&self.dir.join("done.jsonl"))? {
            let row: DoneRow =
                serde_json::from_str(&line).map_err(|e| format!("parse done.jsonl: {e}"))?;
            done.insert(row.key);
        }
        self.seen = seen;
        self.done = done;
        Ok(())
    }

    /// Rewrite seen.jsonl without expired nonces. done.jsonl is permanent and
    /// never compacted. The rewrite is the periodic checkpoint of section 10.
    fn compact(&mut self) -> Result<(), String> {
        let now = now_ms();
        let path = self.dir.join("seen.jsonl");
        let live: Vec<SeenRow> = read_lines(&path)?
            .into_iter()
            .filter_map(|line| serde_json::from_str::<SeenRow>(&line).ok())
            .filter(|row| row.ts == 0 || now - row.ts <= self.window_ms)
            .collect();
        if live.len() == read_lines(&path)?.len() {
            return Ok(());
        }
        let body = live
            .iter()
            .map(|row| serde_json::to_string(row).expect("serialize seen row"))
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(
            &path,
            if body.is_empty() {
                String::new()
            } else {
                body + "\n"
            },
        )
        .map_err(|e| format!("compact seen.jsonl: {e}"))
    }

    pub fn check(&self, nonce: &str, id: &str) -> Result<(), Reject> {
        if self.seen.contains(nonce) {
            return Err(Reject::ReplayedNonce);
        }
        if self.done.contains(id) {
            return Err(Reject::DuplicateTask);
        }
        Ok(())
    }

    /// Atomically reserve a nonce and id before any work starts. Holds a
    /// cross-process lock across the re-read, check and append, so two
    /// schedulers cannot both accept the same task.
    pub fn reserve(&mut self, nonce: &str, id: &str, sandbox: &str) -> Result<(), String> {
        let _lock = LedgerLock::acquire(&self.dir)?;
        self.reload()?;
        match self.check(nonce, id) {
            Ok(()) => {}
            Err(reason) => return Err(reason.as_str().to_owned()),
        }
        let ts = now_ms();
        append(
            &self.dir.join("seen.jsonl"),
            &SeenRow {
                key: nonce.to_owned(),
                ts,
            },
        )?;
        append(
            &self.dir.join("done.jsonl"),
            &DoneRow {
                key: id.to_owned(),
                sandbox: sandbox.to_owned(),
                ts,
            },
        )?;
        self.seen.insert(nonce.to_owned());
        self.done.insert(id.to_owned());
        Ok(())
    }

    pub fn exec_audit(&self, request_id: &str, task_id: &str, rc: i32) -> Result<(), String> {
        append(
            &self.dir.join("exec.jsonl"),
            &ExecRow {
                request_id: request_id.to_owned(),
                id: task_id.to_owned(),
                rc,
            },
        )
    }
}

fn read_lines(path: &PathBuf) -> Result<Vec<String>, String> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let body = fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    Ok(body
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(str::to_owned)
        .collect())
}

fn append<T: Serialize>(path: &PathBuf, row: &T) -> Result<(), String> {
    let line = serde_json::to_string(row).map_err(|e| format!("serialize: {e}"))?;
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| format!("open {}: {e}", path.display()))?;
    file.write_all(line.as_bytes())
        .and_then(|_| file.write_all(b"\n"))
        .map_err(|e| format!("append: {e}"))
}
#[derive(Serialize, Deserialize)]
struct SeenRow {
    key: String,
    #[serde(default)]
    ts: i64,
}
#[derive(Serialize, Deserialize)]
struct DoneRow {
    key: String,
    sandbox: String,
    #[serde(default)]
    ts: i64,
}
#[derive(Serialize)]
struct ExecRow {
    request_id: String,
    id: String,
    rc: i32,
}

/// Terminal record from stdout, or a rejection record (section 2).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TerminalRecord {
    pub v: u32,
    pub kind: String,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub meta: Option<serde_json::Value>,
}

impl TerminalRecord {
    pub fn parse(line: &str) -> Result<Self, String> {
        let record: Self = serde_json::from_str(line).map_err(|e| format!("bad record: {e}"))?;
        if record.v != VERSION {
            return Err(format!("unsupported version {}", record.v));
        }
        match record.kind.as_str() {
            "result" | "rejected" => Ok(record),
            other => Err(format!("unsupported kind {other}")),
        }
    }
}

/// Inputs for the four-way cross-check (section 5).
pub struct Crosscheck<'a> {
    pub record: &'a TerminalRecord,
    pub exit_code: i32,
    pub result_head: &'a str,
    pub meta: Option<&'a serde_json::Value>,
    pub expected_id: &'a str,
}

/// Ok = all four agree; Err = an inconsistency code.
pub fn crosscheck(input: &Crosscheck<'_>) -> Result<(), String> {
    if input.record.kind == "rejected" {
        return if input.exit_code == 2 {
            Ok(())
        } else {
            Err(format!("rejected with exit {}", input.exit_code))
        };
    }
    let status = input.record.status.as_deref().unwrap_or("");
    if input.record.id.as_deref() != Some(input.expected_id) {
        return Err("id mismatch".to_owned());
    }
    let expected_rc = match status {
        "done" => 0,
        "error" => 3,
        other => return Err(format!("unknown status {other}")),
    };
    if input.exit_code != expected_rc {
        return Err(format!("status {status} with exit {}", input.exit_code));
    }
    let head = input.result_head.trim();
    if head != format!("# {status}") {
        return Err(format!("result.md head {head:?} != # {status}"));
    }
    let meta = input.meta.ok_or_else(|| "meta.json missing".to_owned())?;
    let meta_status = meta.get("status").and_then(|v| v.as_str()).unwrap_or("");
    if meta_status != status {
        return Err(format!("meta.status {meta_status:?} != {status:?}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    const SEED: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    const RFC_SEED: &str = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60";
    const RFC_SIG: &str = "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b";

    #[test]
    fn rfc8032_vector_confirms_standard_ed25519() {
        let signer = TaskSigner::from_seed(RFC_SEED).unwrap();
        assert_eq!(hex::encode(signer.signing.sign(b"").to_bytes()), RFC_SIG);
    }
    #[test]
    fn signed_domain_matches_moonbit_order() {
        let signer = TaskSigner::from_seed(SEED).unwrap();
        let env = signer.issue(
            "t1".into(),
            1797132000000,
            "n1".into(),
            "do the thing".into(),
        );
        assert_eq!(env.signed_text(), "t1|1797132000000|n1|do the thing");
        env.verify(&signer.verifying).unwrap();
    }
    #[test]
    fn tampered_text_breaks_signature() {
        let signer = TaskSigner::from_seed(SEED).unwrap();
        let mut env = signer.issue("t1".into(), 1, "n1".into(), "do the thing".into());
        env.text = "rm -rf /".into();
        assert_eq!(env.verify(&signer.verifying), Err(Reject::BadSignature));
    }
    #[test]
    fn version_and_kind_are_checked() {
        let signer = TaskSigner::from_seed(SEED).unwrap();
        let mut env = signer.issue("t1".into(), 1, "n1".into(), "x".into());
        env.v = 2;
        assert_eq!(
            env.verify(&signer.verifying),
            Err(Reject::UnsupportedVersion)
        );
        env.v = 1;
        env.kind = "result".into();
        assert_eq!(env.verify(&signer.verifying), Err(Reject::UnsupportedKind));
    }
    #[test]
    fn ledger_survives_reopen() {
        let dir = std::env::temp_dir().join(format!("fh-task-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        {
            let mut ledger = Ledger::open(dir.clone()).unwrap();
            ledger.reserve("n1", "t1", "sb1").unwrap();
        }
        let ledger = Ledger::open(dir).unwrap();
        assert_eq!(ledger.check("n1", "t2"), Err(Reject::ReplayedNonce));
        assert_eq!(ledger.check("n2", "t1"), Err(Reject::DuplicateTask));
        ledger.check("n2", "t2").unwrap();
    }
    #[test]
    fn expired_nonce_is_dropped_on_reopen() {
        let dir = std::env::temp_dir().join(format!("fh-task-ttl-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let old = now_ms() - DEFAULT_WINDOW_MS - 1000;
        fs::write(
            dir.join("seen.jsonl"),
            format!("{{\"key\":\"n-old\",\"ts\":{old}}}\n"),
        )
        .unwrap();
        let ledger = Ledger::open_with_window(dir, DEFAULT_WINDOW_MS).unwrap();
        assert_eq!(ledger.check("n-old", "t1"), Ok(()));
    }
    #[test]
    fn reserve_is_atomic_across_ledger_instances() {
        let dir = std::env::temp_dir().join(format!("fh-task-atomic-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut a = Ledger::open(dir.clone()).unwrap();
        let mut b = Ledger::open(dir).unwrap();
        a.reserve("n1", "t1", "sb1").unwrap();
        assert_eq!(
            b.reserve("n1", "t2", "sb2"),
            Err("replayed_nonce".to_owned())
        );
        assert_eq!(
            b.reserve("n2", "t1", "sb2"),
            Err("duplicate_task".to_owned())
        );
        b.reserve("n2", "t2", "sb2").unwrap();
    }
    #[test]
    fn reserve_writes_timestamped_rows() {
        let dir = std::env::temp_dir().join(format!("fh-task-ts-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        Ledger::open(dir.clone())
            .unwrap()
            .reserve("n1", "t1", "sb1")
            .unwrap();
        let seen = fs::read_to_string(dir.join("seen.jsonl")).unwrap();
        let done = fs::read_to_string(dir.join("done.jsonl")).unwrap();
        assert!(seen.contains("\"ts\""), "seen row lacks ts: {seen}");
        assert!(done.contains("\"ts\""), "done row lacks ts: {done}");
    }
    #[test]
    fn crosscheck_accepts_consistent_record() {
        let meta = serde_json::json!({"status":"done","model_calls":1,"input_tokens":7,"cached_tokens":0,"output_tokens":2});
        let record = TerminalRecord {
            v: 1,
            kind: "result".into(),
            id: Some("t1".into()),
            status: Some("done".into()),
            reason: None,
            summary: Some("ok".into()),
            meta: Some(meta.clone()),
        };
        let input = Crosscheck {
            record: &record,
            exit_code: 0,
            result_head: "# done",
            meta: Some(&meta),
            expected_id: "t1",
        };
        crosscheck(&input).unwrap();
    }
    #[test]
    fn crosscheck_rejects_head_mismatch() {
        let meta = serde_json::json!({"status":"done"});
        let record = TerminalRecord {
            v: 1,
            kind: "result".into(),
            id: Some("t1".into()),
            status: Some("done".into()),
            reason: None,
            summary: None,
            meta: Some(meta.clone()),
        };
        let input = Crosscheck {
            record: &record,
            exit_code: 0,
            result_head: "# error",
            meta: Some(&meta),
            expected_id: "t1",
        };
        assert!(crosscheck(&input).unwrap_err().contains("result.md head"));
    }
    #[test]
    fn terminal_record_parsing() {
        let line = r#"{"v":1,"kind":"rejected","id":null,"reason":"bad_signature","detail":"x"}"#;
        let record = TerminalRecord::parse(line).unwrap();
        assert_eq!(record.kind, "rejected");
        assert_eq!(record.reason.as_deref(), Some("bad_signature"));
        assert!(TerminalRecord::parse(r#"{"v":2,"kind":"result"}"#).is_err());
    }
}
