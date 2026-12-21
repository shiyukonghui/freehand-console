use base64::Engine;
use fh_node::trust::{normalize_api_key, validate_scheduler_url};
use fh_protocol::secret::SecretString;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

const PEM_BEGIN: &str = "-----BEGIN CERTIFICATE-----";
const PEM_END: &str = "-----END CERTIFICATE-----";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpectedFingerprints {
    pub scheduler_fp: String,
    pub task_fp: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawExpected {
    scheduler_fp: String,
    task_fp: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    runtime_dir: String,
    scheduler_url: String,
    #[serde(default)]
    node_id: Option<String>,
    #[serde(default)]
    apikey: Option<String>,
    #[serde(default)]
    apikey_file: Option<String>,
    #[serde(default)]
    tls_root_ca_file: Option<String>,
    #[serde(default)]
    expected: Option<RawExpected>,
}

#[derive(Clone, Debug)]
pub struct ConsoleConfig {
    pub runtime_dir: PathBuf,
    pub scheduler_url: String,
    pub node_id: Option<String>,
    pub apikey_inline: Option<SecretString>,
    pub apikey_file: Option<PathBuf>,
    pub tls_root_ca_file: Option<PathBuf>,
    pub expected: Option<ExpectedFingerprints>,
}

fn absolute_from_cwd(path: &Path) -> Result<PathBuf, String> {
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    let cwd = std::env::current_dir().map_err(|error| format!("current directory: {error}"))?;
    Ok(cwd.join(path))
}

fn resolve_relative(base: &Path, raw: &str, field: &str) -> Result<PathBuf, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(format!("{field}: must not be empty"));
    }
    let path = Path::new(trimmed);
    Ok(if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    })
}

fn non_empty_option(value: Option<String>) -> Option<String> {
    value.and_then(|item| {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_owned())
        }
    })
}

fn validate_expected_fp(raw: &str, field: &str) -> Result<String, String> {
    if raw.len() != 16
        || !raw
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(format!(
            "{field}: expected 16 lowercase hexadecimal characters"
        ));
    }
    Ok(raw.to_owned())
}

/// Validate a fingerprint supplied on the command line (case-insensitive).
pub fn normalize_fingerprint_arg(raw: &str, flag: &str) -> Result<String, String> {
    if raw.len() != 16 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(format!("{flag}: expected 16 hexadecimal characters"));
    }
    Ok(raw.to_ascii_lowercase())
}

pub fn validate_node_id(raw: &str) -> Result<(), String> {
    if raw.is_empty() || raw.len() > 64 {
        return Err("node_id: expected 1..64 characters".to_owned());
    }
    if !raw
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(
            "node_id: only letters, digits, dot, underscore, and hyphen are allowed".to_owned(),
        );
    }
    Ok(())
}

impl ConsoleConfig {
    pub fn load(path: &Path) -> Result<Self, String> {
        let config_path = absolute_from_cwd(path)?;
        let text = fs::read_to_string(&config_path)
            .map_err(|error| format!("cannot read config {}: {error}", config_path.display()))?;
        let raw: RawConfig = serde_json::from_str(&text)
            .map_err(|error| format!("invalid config {}: {error}", config_path.display()))?;
        Self::from_raw(raw, config_path)
    }

    fn from_raw(raw: RawConfig, config_path: PathBuf) -> Result<Self, String> {
        let config_dir = config_path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        let runtime_dir = resolve_relative(&config_dir, &raw.runtime_dir, "runtime_dir")?;
        let scheduler_url = validate_scheduler_url(&raw.scheduler_url)
            .map_err(|error| format!("scheduler_url: {error}"))?;

        let node_id = non_empty_option(raw.node_id);
        if let Some(node_id) = &node_id {
            validate_node_id(node_id)?;
        }

        let inline = non_empty_option(raw.apikey);
        let file = non_empty_option(raw.apikey_file);
        let (apikey_inline, apikey_file) = match (inline, file) {
            (Some(_), Some(_)) => {
                return Err("configure either apikey or apikey_file, not both".to_owned());
            }
            (None, None) => {
                return Err("one of apikey or apikey_file is required".to_owned());
            }
            (Some(inline), None) => {
                let key = normalize_api_key(&inline).map_err(|error| format!("apikey: {error}"))?;
                (Some(key), None)
            }
            (None, Some(file)) => {
                let path = resolve_relative(&config_dir, &file, "apikey_file")?;
                (None, Some(path))
            }
        };

        let tls_root_ca_file = match non_empty_option(raw.tls_root_ca_file) {
            Some(file) => Some(resolve_relative(&config_dir, &file, "tls_root_ca_file")?),
            None => None,
        };

        let expected = match raw.expected {
            Some(expected) => Some(ExpectedFingerprints {
                scheduler_fp: validate_expected_fp(
                    &expected.scheduler_fp,
                    "expected.scheduler_fp",
                )?,
                task_fp: validate_expected_fp(&expected.task_fp, "expected.task_fp")?,
            }),
            None => None,
        };

        Ok(Self {
            runtime_dir,
            scheduler_url,
            node_id,
            apikey_inline,
            apikey_file,
            tls_root_ca_file,
            expected,
        })
    }

    pub fn load_api_key(&self) -> Result<SecretString, String> {
        if let Some(key) = &self.apikey_inline {
            return Ok(key.clone());
        }
        let path = self
            .apikey_file
            .as_ref()
            .ok_or_else(|| "one of apikey or apikey_file is required".to_owned())?;
        let raw = fs::read_to_string(path)
            .map_err(|error| format!("cannot read apikey_file {}: {error}", path.display()))?;
        normalize_api_key(&raw).map_err(|error| format!("apikey_file {}: {error}", path.display()))
    }

    pub fn load_tls_root_der(&self) -> Result<Option<Vec<u8>>, String> {
        match &self.tls_root_ca_file {
            Some(path) => load_root_certificate_der(path).map(Some),
            None => Ok(None),
        }
    }
}

#[derive(Serialize)]
struct GeneratedExpected {
    scheduler_fp: String,
    task_fp: String,
}

#[derive(Serialize)]
struct GeneratedConfig {
    runtime_dir: String,
    scheduler_url: String,
    node_id: String,
    apikey_file: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    tls_root_ca_file: Option<String>,
    expected: GeneratedExpected,
}

/// Write the self-contained console.config.json produced by `fh-console init`.
/// The config lives in the runtime directory root; relative paths are resolved
/// from that directory by `ConsoleConfig::load`.
pub fn write_generated_config(
    path: &Path,
    scheduler_url: &str,
    node_id: &str,
    apikey_file: &str,
    tls_root_ca_file: Option<&str>,
    expected: &ExpectedFingerprints,
) -> Result<(), String> {
    let scheduler_url =
        validate_scheduler_url(scheduler_url).map_err(|error| format!("scheduler_url: {error}"))?;
    validate_node_id(node_id)?;
    if apikey_file.trim().is_empty() {
        return Err("apikey_file: must not be empty".to_owned());
    }
    let expected = ExpectedFingerprints {
        scheduler_fp: validate_expected_fp(&expected.scheduler_fp, "expected.scheduler_fp")?,
        task_fp: validate_expected_fp(&expected.task_fp, "expected.task_fp")?,
    };
    let value = GeneratedConfig {
        runtime_dir: ".".to_owned(),
        scheduler_url,
        node_id: node_id.to_owned(),
        apikey_file: apikey_file.to_owned(),
        tls_root_ca_file: tls_root_ca_file.map(str::to_owned),
        expected: GeneratedExpected {
            scheduler_fp: expected.scheduler_fp,
            task_fp: expected.task_fp,
        },
    };
    let mut bytes =
        serde_json::to_vec_pretty(&value).map_err(|error| format!("encode config: {error}"))?;
    bytes.push(b'\n');
    fh_node::storage::atomic_write(path, &bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

/// Read a PEM (first CERTIFICATE block) or raw DER root certificate.
/// DER output is validated as a single ASN.1 SEQUENCE.
pub fn load_root_certificate_der(path: &Path) -> Result<Vec<u8>, String> {
    let bytes = fs::read(path).map_err(|error| {
        format!(
            "cannot read TLS root certificate {}: {error}",
            path.display()
        )
    })?;
    if bytes.is_empty() {
        return Err(format!(
            "TLS root certificate file is empty: {}",
            path.display()
        ));
    }
    let der = match std::str::from_utf8(&bytes) {
        Ok(text) if text.contains(PEM_BEGIN) => {
            let start = text
                .find(PEM_BEGIN)
                .map(|index| index + PEM_BEGIN.len())
                .unwrap_or(0);
            let rest = &text[start..];
            let end = rest.find(PEM_END).ok_or_else(|| {
                format!(
                    "invalid PEM certificate in {}: missing END CERTIFICATE marker",
                    path.display()
                )
            })?;
            let compact: String = rest[..end]
                .chars()
                .filter(|character| !character.is_whitespace())
                .collect();
            if compact.is_empty() {
                return Err(format!(
                    "invalid PEM certificate in {}: empty CERTIFICATE block",
                    path.display()
                ));
            }
            base64::engine::general_purpose::STANDARD
                .decode(compact.as_bytes())
                .map_err(|_| {
                    format!(
                        "invalid PEM certificate in {}: malformed base64",
                        path.display()
                    )
                })?
        }
        Ok(text) if text.contains("-----BEGIN ") => {
            return Err(format!(
                "invalid PEM certificate in {}: no CERTIFICATE block found",
                path.display()
            ));
        }
        _ => bytes,
    };
    validate_der_sequence(&der, path)?;
    Ok(der)
}

fn validate_der_sequence(der: &[u8], path: &Path) -> Result<(), String> {
    let invalid = || {
        format!(
            "invalid DER certificate in {}: expected a single ASN.1 SEQUENCE",
            path.display()
        )
    };
    if der.len() < 32 || der[0] != 0x30 {
        return Err(invalid());
    }
    let first = der[1];
    let (_header_len, total_len) = if first & 0x80 == 0 {
        (2usize, 2usize + first as usize)
    } else {
        let count = (first & 0x7f) as usize;
        if count == 0 || count > 4 || der.len() < 2 + count {
            return Err(invalid());
        }
        let mut length = 0usize;
        for byte in &der[2..2 + count] {
            length = length
                .checked_mul(256)
                .and_then(|value| value.checked_add(*byte as usize))
                .ok_or_else(invalid)?;
        }
        let header = 2usize.checked_add(count).ok_or_else(invalid)?;
        (header, header.checked_add(length).ok_or_else(invalid)?)
    };
    if total_len != der.len() {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn write_config(dir: &Path, text: &str) -> PathBuf {
        let path = dir.join("console.config.json");
        fs::write(&path, text).expect("write config");
        path
    }

    #[test]
    fn resolves_relative_paths_and_inline_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_config(
            dir.path(),
            r#"{
                "runtime_dir": "runtime/console",
                "scheduler_url": "wss://scheduler.example:18443/scheduler/ws",
                "node_id": "n_test_01",
                "apikey": "  secret-inline  ",
                "tls_root_ca_file": "certs/ca.der",
                "expected": {
                    "scheduler_fp": "0123456789abcdef",
                    "task_fp": "fedcba9876543210"
                }
            }"#,
        );
        let config = ConsoleConfig::load(&path).unwrap();
        assert_eq!(
            config.runtime_dir,
            dir.path().join("runtime").join("console")
        );
        assert_eq!(
            config.tls_root_ca_file,
            Some(dir.path().join("certs").join("ca.der"))
        );
        assert_eq!(config.node_id.as_deref(), Some("n_test_01"));
        assert_eq!(config.load_api_key().unwrap().expose(), "secret-inline");
        let expected = config.expected.unwrap();
        assert_eq!(expected.scheduler_fp, "0123456789abcdef");
        assert_eq!(expected.task_fp, "fedcba9876543210");
    }

    #[test]
    fn allows_empty_inline_apikey_with_apikey_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_config(
            dir.path(),
            r#"{
                "runtime_dir": "runtime",
                "scheduler_url": "wss://scheduler.example/scheduler/ws",
                "apikey": "",
                "apikey_file": "secrets/conn_apikey.txt"
            }"#,
        );
        let config = ConsoleConfig::load(&path).unwrap();
        assert!(config.apikey_inline.is_none());
        assert_eq!(
            config.apikey_file,
            Some(dir.path().join("secrets").join("conn_apikey.txt"))
        );
        fs::create_dir_all(dir.path().join("secrets")).unwrap();
        let mut file = fs::File::create(config.apikey_file.as_ref().unwrap()).unwrap();
        file.write_all(b"from-file\n").unwrap();
        assert_eq!(config.load_api_key().unwrap().expose(), "from-file");
    }

    #[test]
    fn rejects_missing_required_unknown_and_conflicting_fields() {
        let dir = tempfile::tempdir().unwrap();
        let missing = write_config(dir.path(), r#"{"scheduler_url":"wss://x/ws"}"#);
        assert!(
            ConsoleConfig::load(&missing)
                .unwrap_err()
                .contains("runtime_dir")
        );

        let unknown = write_config(
            dir.path(),
            r#"{
                "runtime_dir": "rt",
                "scheduler_url": "wss://x/ws",
                "apikey": "k",
                "unexpected": true
            }"#,
        );
        assert!(
            ConsoleConfig::load(&unknown)
                .unwrap_err()
                .contains("unexpected")
        );

        let both = write_config(
            dir.path(),
            r#"{
                "runtime_dir": "rt",
                "scheduler_url": "wss://x/ws",
                "apikey": "k",
                "apikey_file": "k.txt"
            }"#,
        );
        assert!(ConsoleConfig::load(&both).unwrap_err().contains("not both"));

        let neither = write_config(
            dir.path(),
            r#"{
                "runtime_dir": "rt",
                "scheduler_url": "wss://x/ws",
                "apikey": "   "
            }"#,
        );
        assert!(
            ConsoleConfig::load(&neither)
                .unwrap_err()
                .contains("required")
        );
    }

    #[test]
    fn rejects_invalid_url_fingerprint_and_node_id() {
        let dir = tempfile::tempdir().unwrap();
        let bad_url = write_config(
            dir.path(),
            r#"{"runtime_dir":"rt","scheduler_url":"ws://x/ws","apikey":"k"}"#,
        );
        assert!(
            ConsoleConfig::load(&bad_url)
                .unwrap_err()
                .contains("wss://")
        );

        let bad_url_query = write_config(
            dir.path(),
            r#"{"runtime_dir":"rt","scheduler_url":"wss://x/ws?token=1","apikey":"k"}"#,
        );
        assert!(
            ConsoleConfig::load(&bad_url_query)
                .unwrap_err()
                .contains("query")
        );

        let bad_fp = write_config(
            dir.path(),
            r#"{
                "runtime_dir": "rt",
                "scheduler_url": "wss://x/ws",
                "apikey": "k",
                "expected": {"scheduler_fp":"0123456789ABCDEF","task_fp":"0123456789abcdef"}
            }"#,
        );
        assert!(
            ConsoleConfig::load(&bad_fp)
                .unwrap_err()
                .contains("lowercase")
        );

        let short_fp = write_config(
            dir.path(),
            r#"{
                "runtime_dir": "rt",
                "scheduler_url": "wss://x/ws",
                "apikey": "k",
                "expected": {"scheduler_fp":"0123","task_fp":"0123456789abcdef"}
            }"#,
        );
        assert!(
            ConsoleConfig::load(&short_fp)
                .unwrap_err()
                .contains("16 lowercase")
        );

        let bad_node = write_config(
            dir.path(),
            r#"{
                "runtime_dir": "rt",
                "scheduler_url": "wss://x/ws",
                "apikey": "k",
                "node_id": "bad node"
            }"#,
        );
        assert!(
            ConsoleConfig::load(&bad_node)
                .unwrap_err()
                .contains("node_id")
        );
    }

    #[test]
    fn cli_fingerprint_normalizes_to_lowercase() {
        assert_eq!(
            normalize_fingerprint_arg("0123456789ABCDEF", "--scheduler-fp").unwrap(),
            "0123456789abcdef"
        );
        assert!(normalize_fingerprint_arg("0123", "--scheduler-fp").is_err());
        assert!(normalize_fingerprint_arg("0123456789abcdeg", "--task-fp").is_err());
    }

    fn fake_der() -> Vec<u8> {
        let mut der = vec![0x30, 40];
        der.extend(std::iter::repeat_n(0x01u8, 40));
        der
    }

    #[test]
    fn loads_first_pem_block_and_raw_der() {
        let dir = tempfile::tempdir().unwrap();
        let der = fake_der();
        let b64 = base64::engine::general_purpose::STANDARD.encode(&der);
        let pem = format!(
            "comment\r\n-----BEGIN PRIVATE KEY-----\r\nAAAA\r\n-----END PRIVATE KEY-----\r\n{PEM_BEGIN}\r\n{}\r\n{}\r\n{PEM_END}\r\nsecond trailing text\r\n{PEM_BEGIN}\r\nAAAA\r\n{PEM_END}\r\n",
            &b64[..16],
            &b64[16..]
        );
        let pem_path = dir.path().join("root.pem");
        fs::write(&pem_path, pem).unwrap();
        assert_eq!(load_root_certificate_der(&pem_path).unwrap(), der);

        let der_path = dir.path().join("root.der");
        fs::write(&der_path, &der).unwrap();
        assert_eq!(load_root_certificate_der(&der_path).unwrap(), der);
    }

    #[test]
    fn rejects_empty_malformed_or_non_certificate_files() {
        let dir = tempfile::tempdir().unwrap();
        let empty = dir.path().join("empty.der");
        fs::write(&empty, b"").unwrap();
        assert!(
            load_root_certificate_der(&empty)
                .unwrap_err()
                .contains("empty")
        );

        let text = dir.path().join("not-cert.pem");
        fs::write(&text, b"not a certificate").unwrap();
        assert!(load_root_certificate_der(&text).is_err());

        let wrong_pem = dir.path().join("key.pem");
        fs::write(
            &wrong_pem,
            b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
        )
        .unwrap();
        assert!(
            load_root_certificate_der(&wrong_pem)
                .unwrap_err()
                .contains("no CERTIFICATE")
        );

        let bad_b64 = dir.path().join("bad.pem");
        fs::write(
            &bad_b64,
            format!("{PEM_BEGIN}\n!!!!\n{PEM_END}\n").as_bytes(),
        )
        .unwrap();
        assert!(
            load_root_certificate_der(&bad_b64)
                .unwrap_err()
                .contains("base64")
        );

        let bad_der = dir.path().join("bad.der");
        fs::write(&bad_der, vec![0x30, 0x05, 0x01, 0x02]).unwrap();
        assert!(
            load_root_certificate_der(&bad_der)
                .unwrap_err()
                .contains("DER")
        );
    }

    #[test]
    fn generated_config_round_trips_with_relative_runtime_and_certificate() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = dir.path().join("runtime root");
        fs::create_dir_all(runtime.join("trust")).unwrap();
        fs::write(runtime.join("trust").join("conn_apikey"), b"key-from-file").unwrap();
        fs::write(runtime.join("worldtodo-ca.pem"), b"cert-placeholder").unwrap();
        let config_path = runtime.join("console.config.json");
        let expected = ExpectedFingerprints {
            scheduler_fp: "0123456789abcdef".into(),
            task_fp: "fedcba9876543210".into(),
        };
        write_generated_config(
            &config_path,
            "wss://scheduler.example:18443/scheduler/ws/",
            "n_generated_01",
            "trust/conn_apikey",
            Some("worldtodo-ca.pem"),
            &expected,
        )
        .unwrap();
        let loaded = ConsoleConfig::load(&config_path).unwrap();
        assert_eq!(
            fs::canonicalize(&loaded.runtime_dir).unwrap(),
            fs::canonicalize(&runtime).unwrap()
        );
        assert_eq!(
            loaded.scheduler_url,
            "wss://scheduler.example:18443/scheduler/ws"
        );
        assert_eq!(loaded.node_id.as_deref(), Some("n_generated_01"));
        assert_eq!(
            loaded.apikey_file.as_deref(),
            Some(runtime.join("trust").join("conn_apikey").as_path())
        );
        assert_eq!(loaded.load_api_key().unwrap().expose(), "key-from-file");
        assert_eq!(
            loaded.tls_root_ca_file.as_deref(),
            Some(runtime.join("worldtodo-ca.pem").as_path())
        );
        let loaded_expected = loaded.expected.unwrap();
        assert_eq!(loaded_expected.scheduler_fp, "0123456789abcdef");
        assert_eq!(loaded_expected.task_fp, "fedcba9876543210");
        // Without a certificate the field is omitted and still parses.
        let no_cert_path = runtime.join("console-no-cert.config.json");
        write_generated_config(
            &no_cert_path,
            "wss://scheduler.example/ws",
            "n_generated_02",
            "trust/conn_apikey",
            None,
            &expected,
        )
        .unwrap();
        let no_cert = ConsoleConfig::load(&no_cert_path).unwrap();
        assert!(no_cert.tls_root_ca_file.is_none());
    }
}
