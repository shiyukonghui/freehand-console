//! Host-side live progress collection for a running task attempt.
//!
//! The communicator polls the attempt session directory (mounted into the task
//! container at /session) every PROGRESS_POLL_MS and produces a bounded,
//! self-contained snapshot. Snapshots are redacted and batched by Supervisor
//! before being sent over the scheduler WSS as a task.progress frame.

use serde_json::{Map, Value, json};
use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::task::JoinHandle;

pub const PROGRESS_POLL_MS: u64 = 2_000;
pub const PROGRESS_MAX_ITEMS: usize = 64;
pub const LIVE_SNAPSHOT_MAX_BYTES: usize = 32 * 1024;
pub const FINAL_SNAPSHOT_MAX_BYTES: usize = 128 * 1024;
pub const PROGRESS_BATCH_TARGET_BYTES: usize = 512 * 1024;

const JOURNAL_KEEP: usize = 40;
const HARNESS_KEEP: usize = 40;
const ACTIVITY_KEEP: usize = 40;
const TRANSCRIPT_MAX_BYTES: u64 = 4 * 1024 * 1024;

pub fn progress_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn clip(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(max_chars).collect();
    out.push('…');
    out
}

fn json_text(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

fn meta_number(meta: &Map<String, Value>, key: &str) -> Value {
    match meta.get(key) {
        Some(Value::Number(number)) => Value::Number(number.clone()),
        _ => Value::from(0),
    }
}

fn meta_number_or_null(meta: &Map<String, Value>, key: &str) -> Value {
    match meta.get(key) {
        Some(Value::Number(number)) => Value::Number(number.clone()),
        _ => Value::Null,
    }
}

fn meta_text(meta: &Map<String, Value>, key: &str) -> String {
    match meta.get(key) {
        Some(Value::String(s)) => s.clone(),
        _ => String::new(),
    }
}

fn meta_bool(meta: &Map<String, Value>, key: &str) -> bool {
    meta.get(key).and_then(Value::as_bool).unwrap_or(false)
}

#[derive(Clone, Debug)]
pub enum SnapshotKind {
    Live,
    Final { status: String },
}

#[derive(Clone, Debug)]
pub struct SnapshotContext {
    pub task_id: String,
    pub attempt: u32,
    pub model: String,
    pub provider: String,
    pub kind: SnapshotKind,
}

pub struct SessionProgressReader {
    root: PathBuf,
    journal_offset: u64,
    journal_events: VecDeque<Value>,
    harness_offset: u64,
    harness_lines: VecDeque<String>,
    meta: Option<Map<String, Value>>,
    transcript_sig: Option<(u64, u64)>,
    activity: Vec<Value>,
}

impl SessionProgressReader {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            journal_offset: 0,
            journal_events: VecDeque::new(),
            harness_offset: 0,
            harness_lines: VecDeque::new(),
            meta: None,
            transcript_sig: None,
            activity: Vec::new(),
        }
    }

    pub fn refresh(&mut self) {
        self.refresh_meta();
        let journal_path = self.root.join("log").join("journal.jsonl");
        let (journal_reset, journal_lines) = read_new_lines(&journal_path, &mut self.journal_offset);
        if journal_reset {
            self.journal_events.clear();
        }
        for line in journal_lines {
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(value) = serde_json::from_str::<Value>(&line)
                && value.is_object()
            {
                self.journal_events.push_back(value);
                while self.journal_events.len() > JOURNAL_KEEP {
                    self.journal_events.pop_front();
                }
            }
        }
        let harness_path = self.root.join("log").join("harness.log");
        let (harness_reset, harness_lines) = read_new_lines(&harness_path, &mut self.harness_offset);
        if harness_reset {
            self.harness_lines.clear();
        }
        for line in harness_lines {
            if line.trim().is_empty() {
                continue;
            }
            self.harness_lines.push_back(clip(&line, 500));
            while self.harness_lines.len() > HARNESS_KEEP {
                self.harness_lines.pop_front();
            }
        }
        self.refresh_transcript();
    }

    fn refresh_meta(&mut self) {
        let path = self.root.join(".state").join("meta.json");
        let Ok(raw) = fs::read_to_string(&path) else {
            return;
        };
        if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&raw) {
            self.meta = Some(map);
        }
    }

    fn refresh_transcript(&mut self) {
        let path = self.root.join("transcript.json");
        let Some(sig) = file_sig(&path) else {
            return;
        };
        if self.transcript_sig == Some(sig) {
            return;
        }
        self.transcript_sig = Some(sig);
        if sig.0 > TRANSCRIPT_MAX_BYTES {
            return;
        }
        let Ok(raw) = fs::read_to_string(&path) else {
            return;
        };
        let Ok(parsed) = serde_json::from_str::<Value>(&raw) else {
            return;
        };
        let items: Vec<Value> = match &parsed {
            Value::Object(map) => match map.get("items") {
                Some(Value::Array(items)) => items.clone(),
                _ => return,
            },
            Value::Array(items) => items.clone(),
            _ => return,
        };
        let activity = extract_activity(&items);
        let start = activity.len().saturating_sub(ACTIVITY_KEEP);
        self.activity = activity[start..].to_vec();
    }
}

fn file_sig(path: &Path) -> Option<(u64, u64)> {
    let meta = fs::metadata(path).ok()?;
    let modified = meta
        .modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    Some((meta.len(), modified))
}

/// Read complete lines appended since offset. A trailing partial line is left
/// unconsumed so a later poll can retry it. If the file shrank (rewritten),
/// reading restarts from the beginning.
fn read_new_lines(path: &Path, offset: &mut u64) -> (bool, Vec<String>) {
    let Ok(meta) = fs::metadata(path) else {
        return (false, Vec::new());
    };
    let len = meta.len();
    let mut reset = false;
    if len < *offset {
        *offset = 0;
        reset = true;
    }
    if len == *offset {
        return (reset, Vec::new());
    }
    let Ok(mut file) = File::open(path) else {
        return (false, Vec::new());
    };
    if file.seek(SeekFrom::Start(*offset)).is_err() {
        return (false, Vec::new());
    }
    let mut buf = Vec::new();
    if file.read_to_end(&mut buf).is_err() {
        return (false, Vec::new());
    }
    let mut lines = Vec::new();
    let mut start = 0usize;
    let mut consumed = 0u64;
    for (i, byte) in buf.iter().enumerate() {
        if *byte == b'\n' {
            let mut line = String::from_utf8_lossy(&buf[start..i]).into_owned();
            if line.ends_with('\r') {
                line.pop();
            }
            lines.push(line);
            consumed += (i - start + 1) as u64;
            start = i + 1;
        }
    }
    *offset += consumed;
    (reset, lines)
}

fn extract_activity(items: &[Value]) -> Vec<Value> {
    let mut out = Vec::new();
    for item in items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
        match ty {
            "function_call" => {
                out.push(json!({
                    "kind": "tool_call",
                    "name": clip(json_text(obj.get("name")).as_str(), 120),
                    "arguments": clip(&json_text(obj.get("arguments")), 400),
                }));
            }
            "function_call_output" => {
                out.push(json!({
                    "kind": "tool_result",
                    "output": clip(&json_text(obj.get("output")), 400),
                }));
            }
            "message" => {
                let role = obj
                    .get("role")
                    .and_then(Value::as_str)
                    .unwrap_or("message")
                    .to_owned();
                if role != "developer" && role != "system"
                    && let Some(content) = obj.get("content")
                {
                    content_activity(&role, content, &mut out);
                }
                if let Some(Value::Array(tool_calls)) = obj.get("tool_calls") {
                    for call in tool_calls {
                        let func = call.get("function");
                        let name = func
                            .and_then(|f| f.get("name"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let args = func.and_then(|f| f.get("arguments"));
                        let args_text = match args {
                            Some(Value::String(s)) => s.clone(),
                            Some(Value::Null) | None => String::new(),
                            Some(other) => other.to_string(),
                        };
                        out.push(json!({
                            "kind": "tool_call",
                            "name": clip(name, 120),
                            "arguments": clip(&args_text, 400),
                        }));
                    }
                }
            }
            _ => {}
        }
    }
    out
}

fn content_activity(role: &str, content: &Value, out: &mut Vec<Value>) {
    match content {
        Value::String(text) => {
            if !text.is_empty() {
                out.push(json!({
                    "kind": "text",
                    "role": role,
                    "text": clip(text, 600),
                }));
            }
        }
        Value::Array(blocks) => {
            for block in blocks {
                let Some(fields) = block.as_object() else {
                    continue;
                };
                match fields.get("type").and_then(Value::as_str).unwrap_or("") {
                    "text" | "input_text" | "output_text" => {
                        let text = fields.get("text").and_then(Value::as_str).unwrap_or("");
                        if !text.is_empty() {
                            out.push(json!({
                                "kind": "text",
                                "role": role,
                                "text": clip(text, 600),
                            }));
                        }
                    }
                    "tool_use" => {
                        let name = fields.get("name").and_then(Value::as_str).unwrap_or("");
                        let input = fields.get("input").cloned().unwrap_or(Value::Null);
                        out.push(json!({
                            "kind": "tool_call",
                            "name": clip(name, 120),
                            "arguments": clip(&json_text(Some(&input)), 400),
                        }));
                    }
                    "tool_result" => {
                        let text = match fields.get("content") {
                            Some(Value::String(s)) => s.clone(),
                            Some(other) => other.to_string(),
                            None => String::new(),
                        };
                        out.push(json!({
                            "kind": "tool_result",
                            "output": clip(&text, 400),
                        }));
                    }
                    "refusal" => {
                        out.push(json!({"kind": "text", "role": "assistant", "text": "[refusal]"}));
                    }
                    "image" => {
                        out.push(json!({"kind": "text", "role": role, "text": "[image]"}));
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
}

fn trim_json_value(value: &Value, max_str_chars: usize, max_items: usize) -> Value {
    match value {
        Value::String(text) => Value::String(clip(text, max_str_chars)),
        Value::Array(items) => {
            let start = items.len().saturating_sub(max_items);
            Value::Array(
                items[start..]
                    .iter()
                    .map(|item| trim_json_value(item, max_str_chars, max_items))
                    .collect(),
            )
        }
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, item) in map.iter().take(64) {
                out.insert(key.clone(), trim_json_value(item, max_str_chars, max_items));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

pub fn build_snapshot(
    reader: &mut SessionProgressReader,
    ctx: &SnapshotContext,
    now_ms: i64,
) -> Value {
    reader.refresh();
    let meta = reader.meta.clone().unwrap_or_default();
    let final_status = match &ctx.kind {
        SnapshotKind::Final { status } => Some(status.clone()),
        SnapshotKind::Live => None,
    };
    let status = match &final_status {
        Some(status) => status.clone(),
        None => {
            let from_meta = meta_text(&meta, "status");
            if !from_meta.is_empty() {
                from_meta
            } else if reader.meta.is_some() || reader.root.join("task.md").exists() {
                "running".to_owned()
            } else {
                "starting".to_owned()
            }
        }
    };
    let is_final = final_status.is_some();
    let kind = if is_final { "final" } else { "snapshot" };
    let counters = json!({
        "model_calls": meta_number(&meta, "model_calls"),
        "tool_calls": meta_number(&meta, "tool_calls"),
        "bash_calls": meta_number(&meta, "bash_calls"),
        "input_tokens": meta_number(&meta, "input_tokens"),
        "cached_tokens": meta_number(&meta, "cached_tokens"),
        "output_tokens": meta_number(&meta, "output_tokens"),
        "cost_usd": meta_number(&meta, "cost_usd"),
        "cost_known": meta_bool(&meta, "cost_known"),
        "max_turns": meta_number_or_null(&meta, "max_turns"),
        "turns_remaining": meta_number_or_null(&meta, "turns_remaining"),
        "elapsed_s": meta_number(&meta, "elapsed_s"),
        "finish_summary": meta_text(&meta, "finish_summary"),
    });
    let turn = match meta.get("turn") {
        Some(Value::Number(number)) => Value::Number(number.clone()),
        _ => Value::Null,
    };
    let event_limit = if is_final { 30 } else { 10 };
    let activity_limit = if is_final { 20 } else { 10 };
    let harness_limit = if is_final { 20 } else { 10 };
    let events: Vec<Value> = reader
        .journal_events
        .iter()
        .rev()
        .take(event_limit)
        .rev()
        .map(|event| trim_json_value(event, 512, 20))
        .collect();
    let activity: Vec<Value> = reader
        .activity
        .iter()
        .rev()
        .take(activity_limit)
        .rev()
        .map(|item| trim_json_value(item, 600, 20))
        .collect();
    let harness_log: Vec<Value> = reader
        .harness_lines
        .iter()
        .rev()
        .take(harness_limit)
        .rev()
        .map(|line| Value::String(clip(line, 300)))
        .collect();
    let result = if is_final {
        let path = reader.root.join("log").join("result.md");
        let raw = fs::read_to_string(&path).unwrap_or_default();
        clip(&raw, 30_000)
    } else {
        String::new()
    };
    let snapshot = json!({
        "v": 1,
        "kind": kind,
        "task_id": ctx.task_id,
        "attempt": ctx.attempt,
        "status": status,
        "model": ctx.model,
        "provider": ctx.provider,
        "updated_at": now_ms,
        "turn": turn,
        "counters": counters,
        "result": result,
        "events": events,
        "activity": activity,
        "harness_log": harness_log,
    });
    let max_bytes = if is_final {
        FINAL_SNAPSHOT_MAX_BYTES
    } else {
        LIVE_SNAPSHOT_MAX_BYTES
    };
    enforce_snapshot_limit(snapshot, max_bytes)
}

fn value_bytes(value: &Value) -> usize {
    serde_json::to_vec(value).map(|bytes| bytes.len()).unwrap_or(usize::MAX)
}

/// Enforce the snapshot wire-size cap. Priority: drop activity first, then
/// events, then harness_log; then shrink result; finally keep a minimal core.
pub fn enforce_snapshot_limit(mut value: Value, max_bytes: usize) -> Value {
    if value_bytes(&value) <= max_bytes {
        return value;
    }
    if let Some(obj) = value.as_object_mut() {
        for key in ["activity", "events", "harness_log"] {
            if let Some(Value::Array(items)) = obj.get_mut(key) {
                items.clear();
            }
        }
    }
    if value_bytes(&value) <= max_bytes {
        return value;
    }
    let original_result = value
        .get("result")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    if !original_result.is_empty() {
        let total = original_result.chars().count();
        let mut limit = total / 2;
        loop {
            let mut trimmed: String = original_result.chars().take(limit).collect();
            if limit < total {
                trimmed.push('…');
            }
            if let Some(obj) = value.as_object_mut() {
                obj.insert("result".to_owned(), Value::String(trimmed));
            }
            if value_bytes(&value) <= max_bytes || limit == 0 {
                break;
            }
            limit /= 2;
        }
    }
    if value_bytes(&value) <= max_bytes {
        return value;
    }
    if let Some(obj) = value.as_object() {
        let keep = [
            "v",
            "kind",
            "task_id",
            "attempt",
            "status",
            "model",
            "provider",
            "updated_at",
            "turn",
            "counters",
        ];
        let mut minimal = Map::new();
        for key in keep {
            if let Some(item) = obj.get(key) {
                minimal.insert(key.to_owned(), item.clone());
            }
        }
        return Value::Object(minimal);
    }
    value
}

pub fn build_final_snapshot(
    session_dir: &Path,
    task_id: &str,
    attempt: u32,
    model: &str,
    provider: &str,
    status: &str,
    now_ms: i64,
) -> Value {
    let mut reader = SessionProgressReader::new(session_dir);
    let ctx = SnapshotContext {
        task_id: task_id.to_owned(),
        attempt,
        model: model.to_owned(),
        provider: provider.to_owned(),
        kind: SnapshotKind::Final {
            status: status.to_owned(),
        },
    };
    build_snapshot(&mut reader, &ctx, now_ms)
}

pub fn spawn_progress_monitor<F>(
    session_dir: PathBuf,
    task_id: String,
    attempt: u32,
    model: String,
    provider: String,
    mut on_snapshot: F,
) -> JoinHandle<()>
where
    F: FnMut(Value, i64) + Send + 'static,
{
    tokio::spawn(async move {
        let mut reader = SessionProgressReader::new(session_dir);
        let ctx = SnapshotContext {
            task_id,
            attempt,
            model,
            provider,
            kind: SnapshotKind::Live,
        };
        let mut ticker = tokio::time::interval(Duration::from_millis(PROGRESS_POLL_MS));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            let now = progress_now_ms();
            let snapshot = build_snapshot(&mut reader, &ctx, now);
            on_snapshot(snapshot, now);
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::OpenOptions;
    use std::io::Write;

    fn live_ctx() -> SnapshotContext {
        SnapshotContext {
            task_id: "t_test".into(),
            attempt: 0,
            model: "m1".into(),
            provider: "openai-responses".into(),
            kind: SnapshotKind::Live,
        }
    }

    #[test]
    fn snapshot_extracts_meta_events_activity_and_logs() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::create_dir_all(root.join(".state")).unwrap();
        fs::create_dir_all(root.join("log")).unwrap();
        fs::write(
            root.join(".state/meta.json"),
            r#"{"status":"running","turn":3,"max_turns":5,"turns_remaining":2,"model_calls":2,"tool_calls":4,"bash_calls":1,"input_tokens":123,"cached_tokens":10,"output_tokens":45,"cost_usd":0.5,"cost_known":true,"elapsed_s":12.5,"finish_summary":"","hidden_meta":"must-not-leak"}"#,
        )
        .unwrap();
        fs::write(
            root.join("log/journal.jsonl"),
            concat!(
                "{\"ts\":1.0,\"turn\":1,\"kind\":\"user\",\"text\":\"hello\"}\n",
                "{\"ts\":2.0,\"turn\":2,\"kind\":\"tool_call\",\"tool\":\"bash\",\"args\":\"ls\"}\n",
                "{\"ts\":3.0,\"turn\":3,\"kind\":\"finish\",\"status\":\"done\"}\n"
            ),
        )
        .unwrap();
        fs::write(root.join("log/harness.log"), "10:00:00 start\n10:00:01 working\n").unwrap();
        fs::write(
            root.join("transcript.json"),
            r#"{"items":[{"type":"message","role":"user","content":[{"type":"input_text","text":"Inspect"}]},{"type":"function_call","name":"bash","arguments":"{\"command\":\"ls\"}"},{"type":"function_call_output","output":"README.md"},{"type":"message","role":"assistant","content":"All good"}]}"#,
        )
        .unwrap();
        let mut reader = SessionProgressReader::new(root);
        let snapshot = build_snapshot(&mut reader, &live_ctx(), 1765000000000);
        assert_eq!(snapshot["kind"], "snapshot");
        assert_eq!(snapshot["status"], "running");
        assert_eq!(snapshot["task_id"], "t_test");
        assert_eq!(snapshot["attempt"], 0);
        assert_eq!(snapshot["model"], "m1");
        assert_eq!(snapshot["provider"], "openai-responses");
        assert_eq!(snapshot["turn"], 3);
        assert_eq!(snapshot["counters"]["model_calls"], 2);
        assert_eq!(snapshot["counters"]["input_tokens"], 123);
        assert_eq!(snapshot["counters"]["cost_known"], true);
        assert_eq!(snapshot["counters"]["max_turns"], 5);
        assert_eq!(snapshot["counters"]["turns_remaining"], 2);
        assert_eq!(snapshot["result"], "");
        assert_eq!(snapshot["events"].as_array().unwrap().len(), 3);
        assert_eq!(snapshot["events"][1]["kind"], "tool_call");
        let activity = snapshot["activity"].as_array().unwrap();
        assert_eq!(activity.len(), 4);
        assert_eq!(activity[0]["kind"], "text");
        assert_eq!(activity[1]["kind"], "tool_call");
        assert_eq!(activity[2]["kind"], "tool_result");
        assert_eq!(snapshot["harness_log"].as_array().unwrap().len(), 2);
        let text = snapshot.to_string();
        assert!(!text.contains("hidden_meta"));
        assert!(!text.contains(&root.display().to_string()));
    }

    #[test]
    fn reader_tolerates_partial_lines_and_file_rewrite() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::create_dir_all(root.join("log")).unwrap();
        let journal = root.join("log/journal.jsonl");
        fs::write(&journal, "{\"kind\":\"a\",\"text\":\"x\"}\n{\"kind\":\"b\"").unwrap();
        let mut reader = SessionProgressReader::new(root);
        reader.refresh();
        assert_eq!(reader.journal_events.len(), 1);
        // Complete the torn second line.
        let mut file = OpenOptions::new().append(true).open(&journal).unwrap();
        file.write_all(b",\"text\":\"y\"}\n").unwrap();
        file.flush().unwrap();
        reader.refresh();
        assert_eq!(reader.journal_events.len(), 2);
        assert_eq!(reader.journal_events[1]["kind"], "b");
        // Rewrite the file shorter: offset must reset and re-read.
        fs::write(&journal, "{\"kind\":\"c\"}\n").unwrap();
        reader.refresh();
        assert_eq!(reader.journal_events.len(), 1);
        assert_eq!(reader.journal_events[0]["kind"], "c");
    }

    #[test]
    fn snapshot_limit_and_final_result_are_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::create_dir_all(root.join(".state")).unwrap();
        fs::create_dir_all(root.join("log")).unwrap();
        fs::write(
            root.join(".state/meta.json"),
            r#"{"status":"running","turn":1,"model_calls":1,"input_tokens":1,"cost_usd":0,"cost_known":false,"elapsed_s":1}"#,
        )
        .unwrap();
        let big = "字".repeat(200_000);
        let mut journal = String::new();
        for i in 0..50 {
            journal.push_str(&format!(
                "{{\"kind\":\"tool_result\",\"tool\":\"bash\",\"output\":\"{}\",\"n\":{}}}\n",
                big, i
            ));
        }
        fs::write(root.join("log/journal.jsonl"), journal).unwrap();
        let items: Vec<Value> = (0..80)
            .map(|i| json!({"type":"message","role":"assistant","content": format!("message-{}-{}", i, big)}))
            .collect();
        fs::write(
            root.join("transcript.json"),
            json!({"items": items}).to_string(),
        )
        .unwrap();
        fs::write(root.join("log/result.md"), format!("# done\n\n{}", big)).unwrap();
        let mut reader = SessionProgressReader::new(root);
        let live = build_snapshot(&mut reader, &live_ctx(), 1765000000000);
        let live_bytes = serde_json::to_vec(&live).unwrap().len();
        assert!(live_bytes <= LIVE_SNAPSHOT_MAX_BYTES, "live bytes {live_bytes}");
        assert_eq!(live["task_id"], "t_test");
        assert!(live["events"].as_array().unwrap().len() <= 10);

        let ctx = SnapshotContext {
            kind: SnapshotKind::Final { status: "done".into() },
            ..live_ctx()
        };
        let final_snapshot = build_snapshot(&mut reader, &ctx, 1765000001000);
        let final_bytes = serde_json::to_vec(&final_snapshot).unwrap().len();
        assert!(final_bytes <= FINAL_SNAPSHOT_MAX_BYTES, "final bytes {final_bytes}");
        assert_eq!(final_snapshot["kind"], "final");
        assert_eq!(final_snapshot["status"], "done");
        assert!(final_snapshot["result"].as_str().unwrap().starts_with("# done"));
    }

    #[test]
    fn final_snapshot_reads_result_even_without_transcript() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("log")).unwrap();
        fs::create_dir_all(dir.path().join(".state")).unwrap();
        fs::write(dir.path().join("log/result.md"), "# done\n\nsummary\n").unwrap();
        fs::write(dir.path().join(".state/meta.json"), r#"{"status":"done","turn":2,"model_calls":2}"#).unwrap();
        let snapshot = build_final_snapshot(dir.path(), "t_final", 1, "m2", "anthropic", "done", 99);
        assert_eq!(snapshot["kind"], "final");
        assert_eq!(snapshot["attempt"], 1);
        assert_eq!(snapshot["turn"], 2);
        assert_eq!(snapshot["counters"]["model_calls"], 2);
        assert_eq!(snapshot["counters"]["max_turns"], Value::Null);
        assert_eq!(snapshot["counters"]["turns_remaining"], Value::Null);
        assert_eq!(snapshot["result"], "# done\n\nsummary\n");
        assert_eq!(snapshot["status"], "done");
    }

    #[tokio::test]
    async fn monitor_emits_snapshots_and_stops_when_aborted() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join(".state")).unwrap();
        fs::write(dir.path().join(".state/meta.json"), r#"{"status":"running","turn":1}"#).unwrap();
        let tx = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
        let tx2 = tx.clone();
        let handle = spawn_progress_monitor(
            dir.path().to_path_buf(),
            "t_live".into(),
            0,
            "m".into(),
            "p".into(),
            move |snapshot, _| {
                tx2.lock().unwrap().push(snapshot);
            },
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
        handle.abort();
        let _ = handle.await;
        let events = tx.lock().unwrap();
        assert!(!events.is_empty());
        assert_eq!(events[0]["task_id"], "t_live");
        assert_eq!(events[0]["status"], "running");
    }
}
