use crate::canonical::{CanonicalError, canonical_json, without_field};
use crate::error::{ProtocolError, RejectCode};
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use serde_json::Value;
use sha2::{Digest, Sha256};

fn bad_signature(detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(RejectCode::BadSignature, detail)
}

pub fn parse_public_key(key_hex: &str) -> Result<VerifyingKey, ProtocolError> {
    let bytes = hex::decode(key_hex).map_err(|_| bad_signature("public key is not hex"))?;
    let bytes: [u8; 32] = bytes
        .try_into()
        .map_err(|_| bad_signature("public key must be 32 bytes"))?;
    VerifyingKey::from_bytes(&bytes).map_err(|_| bad_signature("invalid Ed25519 public key"))
}

pub fn public_key_hex(key: &VerifyingKey) -> String {
    hex::encode(key.to_bytes())
}

/// SHA-256 of the public key bytes, first 16 hex characters. The fingerprint
/// is computed locally and is never accepted from a frame.
pub fn fingerprint(key_hex: &str) -> Result<String, ProtocolError> {
    let key = parse_public_key(key_hex)?;
    let digest = Sha256::digest(key.to_bytes());
    Ok(hex::encode(digest)[..16].to_owned())
}

pub fn verify_bytes(
    key_hex: &str,
    message: &[u8],
    signature_hex: &str,
) -> Result<(), ProtocolError> {
    let key = parse_public_key(key_hex)?;
    let bytes = hex::decode(signature_hex).map_err(|_| bad_signature("signature is not hex"))?;
    let signature =
        Signature::from_slice(&bytes).map_err(|_| bad_signature("signature must be 64 bytes"))?;
    key.verify(message, &signature)
        .map_err(|_| bad_signature("signature does not verify"))
}

pub fn sign_bytes(seed_hex: &str, message: &[u8]) -> Result<String, ProtocolError> {
    let bytes = hex::decode(seed_hex).map_err(|_| bad_signature("seed is not hex"))?;
    let seed: [u8; 32] = bytes
        .try_into()
        .map_err(|_| bad_signature("seed must be 32 bytes"))?;
    let key = SigningKey::from_bytes(&seed);
    Ok(hex::encode(key.sign(message).to_bytes()))
}

pub fn signing_public_key_hex(seed_hex: &str) -> Result<String, ProtocolError> {
    let bytes = hex::decode(seed_hex).map_err(|_| bad_signature("seed is not hex"))?;
    let seed: [u8; 32] = bytes
        .try_into()
        .map_err(|_| bad_signature("seed must be 32 bytes"))?;
    Ok(hex::encode(
        SigningKey::from_bytes(&seed).verifying_key().to_bytes(),
    ))
}

/// Manifest signature domain: canonical JSON of the manifest object without
/// its top-level sig field.
pub fn verify_manifest_value(value: &Value, scheduler_pub_hex: &str) -> Result<(), ProtocolError> {
    let object = value
        .as_object()
        .ok_or_else(|| bad_signature("manifest must be an object"))?;
    let sig = object
        .get("sig")
        .and_then(Value::as_str)
        .ok_or_else(|| bad_signature("manifest has no signature"))?;
    let unsigned = without_field(value, "sig");
    let canonical = canonical_json(&unsigned).map_err(canonical_error)?;
    verify_bytes(scheduler_pub_hex, canonical.as_bytes(), sig)
}

fn canonical_error(error: CanonicalError) -> ProtocolError {
    bad_signature(error.to_string())
}

/// Generic signed control-frame domain:
/// type|mid|ts|canonical_json(body_without_sig).
pub fn verify_control_signature(
    kind: &str,
    mid: &str,
    ts: i64,
    body: &Value,
    scheduler_pub_hex: &str,
) -> Result<(), ProtocolError> {
    let object = body
        .as_object()
        .ok_or_else(|| bad_signature("signed body must be an object"))?;
    let sig = object
        .get("sig")
        .and_then(Value::as_str)
        .ok_or_else(|| bad_signature("control body has no signature"))?;
    let unsigned = without_field(body, "sig");
    let canonical = canonical_json(&unsigned).map_err(canonical_error)?;
    let domain = format!("{kind}|{mid}|{ts}|{canonical}");
    verify_bytes(scheduler_pub_hex, domain.as_bytes(), sig)
}

pub fn control_signing_domain(
    kind: &str,
    mid: &str,
    ts: i64,
    unsigned_body: &Value,
) -> Result<String, ProtocolError> {
    let canonical = canonical_json(unsigned_body).map_err(canonical_error)?;
    Ok(format!("{kind}|{mid}|{ts}|{canonical}"))
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Outer task.assign signature domain from FHTP section 3.1.
pub fn task_assign_domain(
    task_id: &str,
    backend_id: &str,
    revision: u64,
    conn_id: &str,
    envelope_line: &str,
    gateway_key: &str,
    ts: i64,
    deadline_ms: i64,
    request_id: &str,
) -> String {
    format!(
        "{task_id}|{backend_id}|{revision}|{conn_id}|{}|{gateway_key}|{ts}|{deadline_ms}|{request_id}",
        sha256_hex(envelope_line.as_bytes())
    )
}

pub fn verify_task_assign_signature(body: &Value, task_pub_hex: &str) -> Result<(), ProtocolError> {
    let fail = || {
        ProtocolError::new(
            RejectCode::BadAssignSignature,
            "task.assign signature does not verify",
        )
    };
    let object = body.as_object().ok_or_else(fail)?;
    let text = |key: &str| object.get(key).and_then(Value::as_str).ok_or_else(fail);
    let task_id = text("task_id")?;
    let backend_id = text("backend_id")?;
    let revision = object
        .get("revision")
        .and_then(Value::as_u64)
        .ok_or_else(fail)?;
    let conn_id = text("conn_id")?;
    let envelope = text("envelope")?;
    let gateway_key = text("gateway_key")?;
    let ts = object.get("ts").and_then(Value::as_i64).ok_or_else(fail)?;
    let deadline_ms = object
        .get("deadline_ms")
        .and_then(Value::as_i64)
        .ok_or_else(fail)?;
    let request_id = text("request_id")?;
    let sig = text("sig")?;
    let domain = task_assign_domain(
        task_id,
        backend_id,
        revision,
        conn_id,
        envelope,
        gateway_key,
        ts,
        deadline_ms,
        request_id,
    );
    verify_bytes(task_pub_hex, domain.as_bytes(), sig).map_err(|_| fail())
}

/// Confirm is an anti-mistake token, not authentication. Callers must still
/// verify the control-frame signature.
pub fn remove_confirm(plan_id: &str, nonce: &str, backend_id: &str, revision: u64) -> String {
    let value = format!("{plan_id}|{nonce}|{backend_id}|{revision}");
    sha256_hex(value.as_bytes())[..16].to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn seed() -> String {
        hex::encode([7u8; 32])
    }

    #[test]
    fn fingerprints_are_derived_from_key_bytes() {
        let key = signing_public_key_hex(&seed()).unwrap();
        let fp = fingerprint(&key).unwrap();
        assert_eq!(fp.len(), 16);
        assert!(fp.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_eq!(fp, fingerprint(&key).unwrap());
    }

    #[test]
    fn manifest_signature_excludes_only_top_level_sig() {
        let unsigned = json!({"v": 1, "backend_id": "gvx-win", "revision": 37});
        let canonical = canonical_json(&unsigned).unwrap();
        let sig = sign_bytes(&seed(), canonical.as_bytes()).unwrap();
        let key = signing_public_key_hex(&seed()).unwrap();
        let mut manifest = unsigned.clone();
        manifest["sig"] = json!(sig);
        verify_manifest_value(&manifest, &key).unwrap();
        manifest["revision"] = json!(38);
        assert_eq!(
            verify_manifest_value(&manifest, &key).unwrap_err().code,
            RejectCode::BadSignature
        );
    }

    #[test]
    fn control_signature_covers_type_mid_ts_and_unsigned_body() {
        let key = signing_public_key_hex(&seed()).unwrap();
        let unsigned = json!({"revision": 7, "security": true});
        let domain = control_signing_domain("backend.retire", "m_1", 100, &unsigned).unwrap();
        let sig = sign_bytes(&seed(), domain.as_bytes()).unwrap();
        let mut body = unsigned.clone();
        body["sig"] = json!(sig);
        verify_control_signature("backend.retire", "m_1", 100, &body, &key).unwrap();
        for (kind, mid, ts) in [
            ("backend.activate", "m_1", 100),
            ("backend.retire", "m_2", 100),
            ("backend.retire", "m_1", 101),
        ] {
            assert!(verify_control_signature(kind, mid, ts, &body, &key).is_err());
        }
        assert!(verify_control_signature("backend.retire", "m_1", 100, &unsigned, &key).is_err());
    }

    #[test]
    fn task_domain_binds_target_revision_deadline_and_inner_bytes() {
        let key = signing_public_key_hex(&seed()).unwrap();
        let envelope =
            r#"{"v":1,"kind":"task","id":"t_1","ts":10,"nonce":"n","text":"x","sig":"s"}"#;
        let domain = task_assign_domain("t_1", "gvx", 3, "conn", envelope, "gw", 42, 5000, "req");
        let sig = sign_bytes(&seed(), domain.as_bytes()).unwrap();
        let mut body = json!({
            "task_id": "t_1", "request_id": "req", "backend_id": "gvx", "revision": 3,
            "conn_id": "conn", "envelope": envelope, "gateway_key": "gw",
            "deadline_ms": 5000, "sig": sig, "ts": 42
        });
        verify_task_assign_signature(&body, &key).unwrap();
        body["deadline_ms"] = json!(6000);
        assert_eq!(
            verify_task_assign_signature(&body, &key).unwrap_err().code,
            RejectCode::BadAssignSignature
        );
        body["deadline_ms"] = json!(5000);
        body["envelope"] = json!(format!("{envelope}\n"));
        assert!(verify_task_assign_signature(&body, &key).is_err());
    }

    #[test]
    fn confirm_is_public_and_stable() {
        assert_eq!(remove_confirm("p", "n", "gvx", 2).len(), 16);
        assert_ne!(
            remove_confirm("p", "n", "gvx", 2),
            remove_confirm("p", "n", "gvx", 3)
        );
    }
}
