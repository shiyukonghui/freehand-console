use crate::storage::{RuntimePaths, atomic_write_json, read_json};
use fh_protocol::messages::HelloAck;
use fh_protocol::secret::SecretString;
use fh_protocol::sign::{fingerprint, parse_public_key};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::Write;
use std::path::Path;
use url::Url;

pub const CONNECTION_SCHEMA: u32 = 1;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TrustedKeys {
    pub scheduler_pub: String,
    pub task_pub: String,
    pub scheduler_fp: String,
    pub task_fp: String,
    pub pinned_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ConnectionFile {
    pub schema: u32,
    pub scheduler_url: String,
    #[serde(default)]
    pub trusted: Option<TrustedKeys>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeFile {
    node_id: String,
}

/// Only wss URLs without embedded credentials, query strings, or fragments.
pub fn validate_scheduler_url(raw: &str) -> Result<String, String> {
    if raw.trim() != raw || raw.bytes().any(|b| b.is_ascii_control() || b == b' ') {
        return Err("scheduler URL contains whitespace or control characters".to_owned());
    }
    let url = Url::parse(raw).map_err(|_| "scheduler URL is not a valid URL".to_owned())?;
    if url.scheme() != "wss" {
        return Err("scheduler URL must use wss://".to_owned());
    }
    if url.host_str().is_none() {
        return Err("scheduler URL must contain a host".to_owned());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("scheduler URL must not contain user credentials".to_owned());
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err("scheduler URL must not contain a query string or fragment".to_owned());
    }
    Ok(url.to_string().trim_end_matches('/').to_owned())
}

pub fn normalize_api_key(raw: &str) -> Result<SecretString, String> {
    // Windows PowerShell 5.1 pipelines may prepend a UTF-8 BOM when piping a
    // key to stdin; it is transport framing, never part of the apikey.
    let trimmed = raw.trim().trim_start_matches('\u{feff}').trim();
    if trimmed.is_empty() {
        return Err("connection apikey is empty".to_owned());
    }
    if trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err("connection apikey contains whitespace or control characters".to_owned());
    }
    Ok(SecretString::new(trimmed.to_owned()))
}

pub fn load_connection(paths: &RuntimePaths) -> Result<Option<ConnectionFile>, String> {
    let Some(mut file) = read_json::<ConnectionFile>(&paths.connection_file())? else {
        return Ok(None);
    };
    if file.schema != CONNECTION_SCHEMA {
        return Err(format!("unsupported connection schema {}", file.schema));
    }
    file.scheduler_url = validate_scheduler_url(&file.scheduler_url)?;
    if let Some(trusted) = &file.trusted {
        validate_trusted(trusted)?;
    }
    Ok(Some(file))
}

fn validate_trusted(trusted: &TrustedKeys) -> Result<(), String> {
    parse_public_key(&trusted.scheduler_pub).map_err(|e| format!("bad scheduler key: {e}"))?;
    parse_public_key(&trusted.task_pub).map_err(|e| format!("bad task key: {e}"))?;
    let scheduler_fp =
        fingerprint(&trusted.scheduler_pub).map_err(|e| format!("bad scheduler key: {e}"))?;
    let task_fp = fingerprint(&trusted.task_pub).map_err(|e| format!("bad task key: {e}"))?;
    if trusted.scheduler_fp != scheduler_fp || trusted.task_fp != task_fp {
        return Err("stored key fingerprint does not match the stored public key".to_owned());
    }
    Ok(())
}

pub fn read_api_key(paths: &RuntimePaths) -> Result<SecretString, String> {
    let raw = fs::read_to_string(paths.apikey_file())
        .map_err(|_| "connection apikey is not configured".to_owned())?;
    normalize_api_key(&raw)
}

/// Save URL and key while the node is stopped. Changing scheduler URL drops
/// pinned keys because they belong to the scheduler identity; rotating only
/// the apikey leaves pins untouched.
pub fn save_connection(
    paths: &RuntimePaths,
    scheduler_url: &str,
    api_key: &str,
    now_ms: i64,
) -> Result<ConnectionFile, String> {
    let scheduler_url = validate_scheduler_url(scheduler_url)?;
    let key = normalize_api_key(api_key)?;
    let previous = load_connection(paths)?;
    let trusted = previous
        .filter(|old| old.scheduler_url == scheduler_url)
        .and_then(|old| old.trusted);
    write_api_key(paths, &key)?;
    let next = ConnectionFile {
        schema: CONNECTION_SCHEMA,
        scheduler_url,
        trusted,
    };
    atomic_write_json(&paths.connection_file(), &next)?;
    let _ = now_ms;
    Ok(next)
}

pub fn write_api_key(paths: &RuntimePaths, key: &SecretString) -> Result<(), String> {
    let path = paths.apikey_file();
    let parent = path
        .parent()
        .ok_or_else(|| "apikey path has no parent".to_owned())?;
    fs::create_dir_all(parent).map_err(|e| format!("create trust dir: {e}"))?;
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&path)
        .map_err(|e| format!("open apikey file: {e}"))?;
    file.write_all(key.expose().as_bytes())
        .map_err(|e| format!("write apikey file: {e}"))?;
    file.sync_all()
        .map_err(|e| format!("sync apikey file: {e}"))?;
    Ok(())
}

pub fn save_trusted_keys(
    paths: &RuntimePaths,
    connection: &ConnectionFile,
    ack: &HelloAck,
    now_ms: i64,
) -> Result<TrustedKeys, String> {
    parse_public_key(&ack.scheduler_pub).map_err(|e| format!("bad scheduler key: {e}"))?;
    parse_public_key(&ack.task_pub).map_err(|e| format!("bad task key: {e}"))?;
    let candidate = TrustedKeys {
        scheduler_pub: ack.scheduler_pub.clone(),
        task_pub: ack.task_pub.clone(),
        scheduler_fp: fingerprint(&ack.scheduler_pub).map_err(|e| e.to_string())?,
        task_fp: fingerprint(&ack.task_pub).map_err(|e| e.to_string())?,
        pinned_at: now_ms,
    };
    if let Some(existing) = &connection.trusted {
        if existing.scheduler_pub != candidate.scheduler_pub
            || existing.task_pub != candidate.task_pub
        {
            return Err("trust_mismatch: scheduler keys differ from the pinned keys".to_owned());
        }
        return Ok(existing.clone());
    }
    let next = ConnectionFile {
        schema: CONNECTION_SCHEMA,
        scheduler_url: connection.scheduler_url.clone(),
        trusted: Some(candidate.clone()),
    };
    atomic_write_json(&paths.connection_file(), &next)?;
    Ok(candidate)
}

pub fn trusted_matches(trusted: &TrustedKeys, ack: &HelloAck) -> Result<(), String> {
    validate_trusted(trusted)?;
    if trusted.scheduler_pub != ack.scheduler_pub || trusted.task_pub != ack.task_pub {
        return Err("trust_mismatch: hello_ack keys do not match pinned keys".to_owned());
    }
    Ok(())
}

pub fn load_or_create_node_id(paths: &RuntimePaths) -> Result<String, String> {
    let path = paths.node_file();
    if let Some(file) = read_json::<NodeFile>(&path)? {
        if file.node_id.is_empty() || file.node_id.len() > 64 {
            return Err("stored node_id is invalid".to_owned());
        }
        return Ok(file.node_id);
    }
    let mut bytes = [0u8; 12];
    getrandom::fill(&mut bytes).map_err(|e| format!("random node id: {e}"))?;
    let node_id = format!("n_{}", hex::encode(bytes));
    atomic_write_json(
        &path,
        &NodeFile {
            node_id: node_id.clone(),
        },
    )?;
    Ok(node_id)
}

pub fn node_file_exists(path: &Path) -> bool {
    path.exists()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::NodeLock;
    use fh_protocol::sign::{sign_bytes, signing_public_key_hex};

    fn ack(seed_s: [u8; 32], seed_t: [u8; 32]) -> HelloAck {
        HelloAck {
            session_id: "s".into(),
            conn_id: "c".into(),
            scheduler_pub: signing_public_key_hex(&hex::encode(seed_s)).unwrap(),
            task_pub: signing_public_key_hex(&hex::encode(seed_t)).unwrap(),
            model: serde_json::Value::Null,
            backend_policy: serde_json::Value::Null,
            server_ts: 1,
        }
    }

    #[test]
    fn api_key_normalization_strips_whitespace_and_bom() {
        let key = normalize_api_key("\u{feff}  key-with-bom \r\n").unwrap();
        assert_eq!(key.expose(), "key-with-bom");
        assert!(normalize_api_key("\u{feff} \r\n").is_err());
    }

    #[test]
    fn only_clean_wss_urls_are_accepted() {
        assert!(validate_scheduler_url("wss://scheduler.example/ws").is_ok());
        for bad in [
            "https://scheduler.example/ws",
            "ws://127.0.0.1:1",
            "wss://user:pass@example/ws",
            "wss://example/ws?token=x",
            "wss://example/ws#fragment",
            "wss://example/a b",
        ] {
            assert!(validate_scheduler_url(bad).is_err(), "accepted {bad}");
        }
    }

    #[test]
    fn config_keeps_pins_across_key_rotation_but_not_url_change() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        let _lock = NodeLock::acquire(&paths).unwrap();
        let first = save_connection(&paths, "wss://one.example/ws", "key-one", 1).unwrap();
        assert!(first.trusted.is_none());
        let ack = ack([1u8; 32], [2u8; 32]);
        save_trusted_keys(&paths, &first, &ack, 2).unwrap();
        let rotated = save_connection(&paths, "wss://one.example/ws", "key-two", 3).unwrap();
        assert!(rotated.trusted.is_some());
        assert_eq!(read_api_key(&paths).unwrap().expose(), "key-two");
        let moved = save_connection(&paths, "wss://two.example/ws", "key-two", 4).unwrap();
        assert!(moved.trusted.is_none());
        let stored = fs::read_to_string(paths.connection_file()).unwrap();
        assert!(!stored.contains("key-one") && !stored.contains("key-two"));
    }

    #[test]
    fn pin_mismatch_is_refused_without_rewriting() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        let _lock = NodeLock::acquire(&paths).unwrap();
        let first = save_connection(&paths, "wss://one.example/ws", "key", 1).unwrap();
        let old_ack = ack([1u8; 32], [2u8; 32]);
        save_trusted_keys(&paths, &first, &old_ack, 2).unwrap();
        let updated = load_connection(&paths).unwrap().unwrap();
        let new_ack = ack([3u8; 32], [2u8; 32]);
        let error = save_trusted_keys(&paths, &updated, &new_ack, 3).unwrap_err();
        assert!(error.contains("trust_mismatch"));
        assert_eq!(
            load_connection(&paths)
                .unwrap()
                .unwrap()
                .trusted
                .unwrap()
                .scheduler_pub,
            old_ack.scheduler_pub
        );
    }

    #[test]
    fn node_id_is_persistent_and_restricted_key_file_has_no_json_wrapper() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        let _lock = NodeLock::acquire(&paths).unwrap();
        let a = load_or_create_node_id(&paths).unwrap();
        let b = load_or_create_node_id(&paths).unwrap();
        assert_eq!(a, b);
        save_connection(&paths, "wss://one.example/ws", "only-this", 1).unwrap();
        assert_eq!(
            fs::read_to_string(paths.apikey_file()).unwrap(),
            "only-this"
        );
        assert!(
            !fs::read_to_string(paths.connection_file())
                .unwrap()
                .contains("only-this")
        );
        let _ = sign_bytes(&hex::encode([1u8; 32]), b"x").unwrap();
    }
}
