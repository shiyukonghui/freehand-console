use crate::canonical::canonical_json;
use crate::error::{ProtocolError, RejectCode};
use crate::frame::VERSION;
use crate::sign::verify_manifest_value;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub v: u32,
    pub backend_id: String,
    pub revision: u64,
    pub kind: String,
    pub created: i64,
    pub expires_at: i64,
    #[serde(default)]
    pub retired: bool,
    pub artifacts: Vec<Artifact>,
    pub model: ModelConfig,
    pub sig: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub role: String,
    pub name: String,
    pub digest: String,
    pub size: u64,
    pub transport: String,
    #[serde(default)]
    pub meta: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ModelConfig {
    pub api_base: String,
    pub model: String,
    pub provider: String,
    #[serde(default)]
    pub params: Value,
    pub api_key_env: String,
}

impl Manifest {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.v != VERSION {
            return Err(ProtocolError::new(
                RejectCode::UnsupportedVersion,
                "manifest version must be 1",
            ));
        }
        if self.kind != "gvx" {
            return Err(ProtocolError::new(
                RejectCode::UnsupportedKind,
                "only gvx manifests are supported",
            ));
        }
        if self.backend_id.is_empty() || self.backend_id.len() > 128 {
            return Err(invalid("backend_id is empty or too long"));
        }
        if self.sig.is_empty() {
            return Err(ProtocolError::new(
                RejectCode::BadSignature,
                "manifest has no signature",
            ));
        }
        if self.created <= 0 || self.expires_at <= 0 {
            return Err(ProtocolError::new(
                RejectCode::BadTimestamp,
                "timestamps must be epoch milliseconds",
            ));
        }
        if self.artifacts.is_empty() {
            return Err(invalid("manifest must list artifacts"));
        }
        let mut seen = HashSet::new();
        for artifact in &self.artifacts {
            if !matches!(
                artifact.role.as_str(),
                "rungvx" | "image" | "workload" | "template" | "policy"
            ) {
                return Err(ProtocolError::new(
                    RejectCode::UnsupportedKind,
                    "unknown artifact role",
                ));
            }
            validate_relative_name(&artifact.name)?;
            validate_digest(&artifact.digest)?;
            if !matches!(artifact.transport.as_str(), "inline" | "https" | "chunked") {
                return Err(ProtocolError::new(
                    RejectCode::UnsupportedKind,
                    "unknown artifact transport",
                ));
            }
            if !seen.insert((artifact.role.clone(), artifact.name.clone())) {
                return Err(invalid("duplicate artifact role/name"));
            }
        }
        validate_env_name(&self.model.api_key_env)?;
        if self.model.params.is_null() {
            return Ok(());
        }
        if !self.model.params.is_object() {
            return Err(invalid("model.params must be an object"));
        }
        Ok(())
    }

    pub fn artifact(&self, role: &str, name: &str) -> Option<&Artifact> {
        self.artifacts
            .iter()
            .find(|artifact| artifact.role == role && artifact.name == name)
    }

    pub fn artifact_relative_path(&self, artifact: &Artifact) -> Result<String, ProtocolError> {
        validate_relative_name(&artifact.name)?;
        let prefix = match artifact.role.as_str() {
            "image" => "images/",
            "workload" => "workload/",
            "template" => "template/",
            _ => "",
        };
        Ok(format!("{prefix}{}", artifact.name.replace('\\', "/")))
    }

    pub fn signed_unsigned_json(&self) -> Result<String, ProtocolError> {
        let mut value = serde_json::to_value(self)
            .map_err(|error| invalid(&format!("manifest serialization: {error}")))?;
        if let Value::Object(map) = &mut value {
            map.remove("sig");
        }
        canonical_json(&value).map_err(|error| invalid(&error.to_string()))
    }
}

pub fn verify_manifest_bytes(
    raw: &[u8],
    scheduler_pub_hex: &str,
) -> Result<Manifest, ProtocolError> {
    let value: Value = serde_json::from_slice(raw)
        .map_err(|error| ProtocolError::new(RejectCode::BadJson, error.to_string()))?;
    verify_manifest_value(&value, scheduler_pub_hex)?;
    let manifest: Manifest = serde_json::from_value(value)
        .map_err(|error| ProtocolError::new(RejectCode::BadJson, error.to_string()))?;
    manifest.validate()?;
    Ok(manifest)
}

pub fn validate_digest(digest: &str) -> Result<(), ProtocolError> {
    let Some(hex_part) = digest.strip_prefix("sha256:") else {
        return Err(ProtocolError::new(
            RejectCode::BadSignature,
            "digest must start with sha256:",
        ));
    };
    if hex_part.len() != 64 || !hex_part.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ProtocolError::new(
            RejectCode::BadSignature,
            "digest must be 64 hex characters",
        ));
    }
    Ok(())
}

pub fn validate_relative_name(name: &str) -> Result<(), ProtocolError> {
    if name.is_empty() || name.len() > 512 {
        return Err(invalid("artifact name has invalid length"));
    }
    if name.starts_with('/') || name.starts_with('\\') || name.contains('\\') || name.contains('\0')
    {
        return Err(invalid("artifact name must be a relative POSIX path"));
    }
    if name.contains(':') {
        return Err(invalid(
            "artifact name must not contain a drive or stream separator",
        ));
    }
    for segment in name.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(invalid("artifact name contains an unsafe segment"));
        }
        let stem = segment
            .split('.')
            .next()
            .unwrap_or(segment)
            .to_ascii_uppercase();
        let reserved = matches!(
            stem.as_str(),
            "CON"
                | "PRN"
                | "AUX"
                | "NUL"
                | "COM1"
                | "COM2"
                | "COM3"
                | "COM4"
                | "COM5"
                | "COM6"
                | "COM7"
                | "COM8"
                | "COM9"
                | "LPT1"
                | "LPT2"
                | "LPT3"
                | "LPT4"
                | "LPT5"
                | "LPT6"
                | "LPT7"
                | "LPT8"
                | "LPT9"
        );
        if reserved || segment.ends_with('.') || segment.ends_with(' ') {
            return Err(invalid("artifact name uses a reserved Windows name"));
        }
    }
    Ok(())
}

fn validate_env_name(name: &str) -> Result<(), ProtocolError> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err(invalid("model.api_key_env is empty"));
    };
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(invalid("model.api_key_env is not a valid environment name"));
    }
    Ok(())
}

fn invalid(detail: &str) -> ProtocolError {
    ProtocolError::new(RejectCode::BadJson, detail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sign::{sign_bytes, signing_public_key_hex};

    fn raw(rev: u64, key_seed: &str) -> (Manifest, Vec<u8>) {
        let mut manifest = Manifest {
            v: 1,
            backend_id: "gvx-win-amd64".into(),
            revision: rev,
            kind: "gvx".into(),
            created: 1000,
            expires_at: 10_000,
            retired: false,
            artifacts: vec![Artifact {
                role: "rungvx".into(),
                name: "rungvx.exe".into(),
                digest: format!("sha256:{}", "ab".repeat(32)),
                size: 10,
                transport: "https".into(),
                meta: None,
            }],
            model: ModelConfig {
                api_base: "https://model.example/v1".into(),
                model: "m".into(),
                provider: "p".into(),
                params: serde_json::json!({"temperature": 1, "tags": ["a"]}),
                api_key_env: "MODEL_API_KEY".into(),
            },
            sig: String::new(),
        };
        let unsigned = manifest.signed_unsigned_json().unwrap();
        manifest.sig = sign_bytes(key_seed, unsigned.as_bytes()).unwrap();
        let raw = serde_json::to_vec(&manifest).unwrap();
        (manifest, raw)
    }

    #[test]
    fn signed_manifest_verifies_from_original_bytes() {
        let seed = hex::encode([3u8; 32]);
        let (_, bytes) = raw(4, &seed);
        let key = signing_public_key_hex(&seed).unwrap();
        let manifest = verify_manifest_bytes(&bytes, &key).unwrap();
        assert_eq!(manifest.revision, 4);
        let tampered = String::from_utf8(bytes)
            .unwrap()
            .replace("\"revision\":4", "\"revision\":5");
        assert_eq!(
            verify_manifest_bytes(tampered.as_bytes(), &key)
                .unwrap_err()
                .code,
            RejectCode::BadSignature
        );
    }

    #[test]
    fn rejects_unsafe_names_and_bad_digests() {
        assert!(validate_relative_name("images/a.tar").is_ok());
        for name in [
            "../a",
            "a/../../b",
            "/abs",
            "C:a",
            "a\\b",
            "CON",
            "template/config.json:stream",
        ] {
            assert!(validate_relative_name(name).is_err(), "accepted {name}");
        }
        assert!(validate_digest(&format!("sha256:{}", "0".repeat(64))).is_ok());
        assert!(validate_digest("md5:abc").is_err());
    }
}
