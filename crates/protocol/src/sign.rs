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

/// Domain suffix for optional task-level model candidates. Missing, null or an
/// empty array keeps the legacy v1 domain byte-for-byte unchanged.
pub fn task_assign_models_suffix(models: Option<&Value>) -> Result<String, ProtocolError> {
    let bad = || {
        ProtocolError::new(
            RejectCode::BadAssignSignature,
            "task.assign models are invalid",
        )
    };
    match models {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::Array(items)) if items.is_empty() => Ok(String::new()),
        Some(value @ Value::Array(_)) => {
            let canonical = canonical_json(value).map_err(|_| bad())?;
            Ok(format!("|{}", sha256_hex(canonical.as_bytes())))
        }
        Some(_) => Err(bad()),
    }
}

/// Domain suffix for optional task-level max_turns. Missing/null keeps the
/// domain unchanged; any integer is bound as \`|max_turns:{n}\` (the runtime
/// enforces the 1..=1_000_000 range and rejects invalid values with
/// \`invalid_max_turns\`).
pub fn task_assign_max_turns_suffix(max_turns: Option<i64>) -> Result<String, ProtocolError> {
    match max_turns {
        None => Ok(String::new()),
        Some(n) => Ok(format!("|max_turns:{n}")),
    }
}

/// Full task.assign outer signing domain with optional model candidates and
/// optional task-level max_turns (models suffix first, then max_turns suffix).
pub fn task_assign_domain_full(
    task_id: &str,
    backend_id: &str,
    revision: u64,
    conn_id: &str,
    envelope_line: &str,
    gateway_key: &str,
    ts: i64,
    deadline_ms: i64,
    request_id: &str,
    models: Option<&Value>,
    max_turns: Option<i64>,
) -> Result<String, ProtocolError> {
    let base = task_assign_domain(
        task_id,
        backend_id,
        revision,
        conn_id,
        envelope_line,
        gateway_key,
        ts,
        deadline_ms,
        request_id,
    );
    Ok(format!(
        "{}{}{}",
        base,
        task_assign_models_suffix(models)?,
        task_assign_max_turns_suffix(max_turns)?
    ))
}

/// Full task.assign outer signing domain with optional task-level model candidates.
pub fn task_assign_domain_with_models(
    task_id: &str,
    backend_id: &str,
    revision: u64,
    conn_id: &str,
    envelope_line: &str,
    gateway_key: &str,
    ts: i64,
    deadline_ms: i64,
    request_id: &str,
    models: Option<&Value>,
) -> Result<String, ProtocolError> {
    task_assign_domain_full(
        task_id,
        backend_id,
        revision,
        conn_id,
        envelope_line,
        gateway_key,
        ts,
        deadline_ms,
        request_id,
        models,
        None,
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
    let max_turns = match object.get("max_turns") {
        None | Some(Value::Null) => None,
        Some(Value::Number(n)) => Some(n.as_i64().ok_or_else(fail)?),
        Some(_) => return Err(fail()),
    };
    let domain = task_assign_domain_full(
        task_id,
        backend_id,
        revision,
        conn_id,
        envelope,
        gateway_key,
        ts,
        deadline_ms,
        request_id,
        object.get("models"),
        max_turns,
    )
    .map_err(|_| fail())?;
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
    fn workspace_grant_matches_shared_vector() {
        let unsigned = json!({
            "grant_id": "wsg_0123456789abcdef01234567",
            "task_id": "t_abc",
            "request_id": "r_abc",
            "conn_id": "conn",
            "workspace_id": "ws_0123456789abcdef01234567",
            "repo_id": 3,
            "repo_name": "demo",
            "repo_url": "https://example.com/o/r.git",
            "base_ref": "main",
            "base_commit": "",
            "mode": "write",
            "branch": "wt/task-1/a2",
            "agent_user_id": 9,
            "agent_account": "dev01",
            "protected_paths": [".github/workflows/**"],
            "credential": {"username": "x-access-token", "token": "secret-token", "expires_at": 2000},
            "expires_at": 2000
        });
        let domain =
            control_signing_domain("workspace.grant", "m_ws1", 1765000000000, &unsigned).unwrap();
        let sig = sign_bytes(&seed(), domain.as_bytes()).unwrap();
        assert_eq!(
            sig,
            "7c9af0406a569c9ba8ee020d9b582519a09cd2d9fa272fe04c6ffa16ca08d9a4175068bd5351613769f5523603d07f77a9d590dd246f4b7e770f819f7760380a"
        );
        let mut body = unsigned;
        body["sig"] = json!(sig);
        let key = signing_public_key_hex(&seed()).unwrap();
        verify_control_signature("workspace.grant", "m_ws1", 1765000000000, &body, &key).unwrap();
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
    fn task_domain_with_models_binds_candidate_order_and_api_base() {
        let key = signing_public_key_hex(&seed()).unwrap();
        let envelope =
            r#"{"v":1,"kind":"task","id":"t_1","ts":10,"nonce":"n","text":"x","sig":"s"}"#;
        let models = json!([
            {"model_id": 13, "provider_id": 2, "api_base": "https://a.example/v1", "model": "m1", "provider": "openai-responses", "api_key_env": "K1"},
            {"model_id": 12, "provider_id": 3, "api_base": "https://b.example/v1", "model": "m2", "provider": "anthropic", "api_key_env": "K2"}
        ]);
        let legacy = task_assign_domain("t_1", "gvx", 3, "conn", envelope, "gw", 42, 5000, "req");
        assert_eq!(
            task_assign_domain_with_models(
                "t_1", "gvx", 3, "conn", envelope, "gw", 42, 5000, "req", None
            )
            .unwrap(),
            legacy
        );
        assert_eq!(
            task_assign_domain_with_models(
                "t_1",
                "gvx",
                3,
                "conn",
                envelope,
                "gw",
                42,
                5000,
                "req",
                Some(&json!([]))
            )
            .unwrap(),
            legacy
        );
        let domain = task_assign_domain_with_models(
            "t_1",
            "gvx",
            3,
            "conn",
            envelope,
            "gw",
            42,
            5000,
            "req",
            Some(&models),
        )
        .unwrap();
        let canonical = canonical_json(&models).unwrap();
        assert_eq!(
            domain,
            format!("{}|{}", legacy, sha256_hex(canonical.as_bytes()))
        );
        let sig = sign_bytes(&seed(), domain.as_bytes()).unwrap();
        let body = json!({
            "task_id": "t_1", "request_id": "req", "backend_id": "gvx", "revision": 3,
            "conn_id": "conn", "envelope": envelope, "gateway_key": "gw",
            "deadline_ms": 5000, "sig": sig, "ts": 42, "models": models
        });
        verify_task_assign_signature(&body, &key).unwrap();

        let mut tampered = body.clone();
        tampered["models"][0]["api_base"] = json!("https://evil.example/v1");
        assert_eq!(
            verify_task_assign_signature(&tampered, &key)
                .unwrap_err()
                .code,
            RejectCode::BadAssignSignature
        );
        let mut swapped = body.clone();
        swapped["models"].as_array_mut().unwrap().reverse();
        assert!(verify_task_assign_signature(&swapped, &key).is_err());
        let mut dropped = body.clone();
        dropped.as_object_mut().unwrap().remove("models");
        assert!(verify_task_assign_signature(&dropped, &key).is_err());
    }

    #[test]
    fn task_models_domain_matches_shared_cross_language_vector() {
        let seed = hex::encode([0x11u8; 32]);
        let key = signing_public_key_hex(&seed).unwrap();
        let envelope =
            r#"{"v":1,"kind":"task","id":"t_1","ts":10,"nonce":"n","text":"x","sig":"s"}"#;
        let models = json!([{
            "model_id": 13, "provider_id": 2, "api_base": "https://a.example/v1",
            "model": "m1", "provider": "openai-responses",
            "api_key_env": "WORLDTODO_PROVIDER_2_API_KEY"
        }]);
        let domain = task_assign_domain_with_models(
            "t_1",
            "gvx",
            3,
            "conn",
            envelope,
            "gw",
            42,
            5000,
            "req",
            Some(&models),
        )
        .unwrap();
        let expected_domain = "t_1|gvx|3|conn|a5041db7cf5778bf68ab9b7478ced64c07a6cf851d9861c10dd4b04582604fa0|gw|42|5000|req|a05842c73654f58e52ac4bc346f3b7f38bde7a8da7dfac0583dad55d96ff2d48";
        assert_eq!(domain, expected_domain);
        let sig = sign_bytes(&seed, domain.as_bytes()).unwrap();
        assert_eq!(
            sig,
            "886e6f940fed2dbc84c3cb1b559f2a7ff227ed725e9f2b709418c3cc76ca3ccf34205b6f2992fd11dc4e3eb63378fdb0a845e6d4b18e5d19bbe1223b39797a02"
        );
        let body = json!({
            "task_id": "t_1", "request_id": "req", "backend_id": "gvx", "revision": 3,
            "conn_id": "conn", "envelope": envelope, "gateway_key": "gw",
            "deadline_ms": 5000, "sig": sig, "ts": 42, "models": models
        });
        verify_task_assign_signature(&body, &key).unwrap();
    }

    #[test]
    fn task_domain_with_max_turns_matches_shared_cross_language_vector() {
        let seed = hex::encode([0x11u8; 32]);
        let key = signing_public_key_hex(&seed).unwrap();
        let envelope =
            r#"{"v":1,"kind":"task","id":"t_1","ts":10,"nonce":"n","text":"x","sig":"s"}"#;
        let models = json!([{
            "model_id": 13, "provider_id": 2, "api_base": "https://a.example/v1",
            "model": "m1", "provider": "openai-responses",
            "api_key_env": "WORLDTODO_PROVIDER_2_API_KEY"
        }]);
        let base = "t_1|gvx|3|conn|a5041db7cf5778bf68ab9b7478ced64c07a6cf851d9861c10dd4b04582604fa0|gw|42|5000|req";
        let models_hash = "a05842c73654f58e52ac4bc346f3b7f38bde7a8da7dfac0583dad55d96ff2d48";
        assert_eq!(task_assign_max_turns_suffix(None).unwrap(), "");
        assert_eq!(task_assign_max_turns_suffix(Some(7)).unwrap(), "|max_turns:7");
        assert_eq!(
            task_assign_domain_full(
                "t_1", "gvx", 3, "conn", envelope, "gw", 42, 5000, "req", None, None
            )
            .unwrap(),
            base
        );
        assert_eq!(
            task_assign_domain_full(
                "t_1",
                "gvx",
                3,
                "conn",
                envelope,
                "gw",
                42,
                5000,
                "req",
                Some(&json!([])),
                Some(7)
            )
            .unwrap(),
            format!("{base}|max_turns:7")
        );
        let domain = task_assign_domain_full(
            "t_1",
            "gvx",
            3,
            "conn",
            envelope,
            "gw",
            42,
            5000,
            "req",
            Some(&models),
            Some(7),
        )
        .unwrap();
        assert_eq!(domain, format!("{base}|{models_hash}|max_turns:7"));
        let sig = sign_bytes(&seed, domain.as_bytes()).unwrap();
        let body = json!({
            "task_id": "t_1", "request_id": "req", "backend_id": "gvx", "revision": 3,
            "conn_id": "conn", "envelope": envelope, "gateway_key": "gw",
            "deadline_ms": 5000, "sig": sig, "ts": 42, "models": models,
            "max_turns": 7
        });
        verify_task_assign_signature(&body, &key).unwrap();
        let mut tampered = body.clone();
        tampered["max_turns"] = json!(8);
        assert_eq!(
            verify_task_assign_signature(&tampered, &key)
                .unwrap_err()
                .code,
            RejectCode::BadAssignSignature
        );
        let mut dropped = body.clone();
        dropped.as_object_mut().unwrap().remove("max_turns");
        assert!(verify_task_assign_signature(&dropped, &key).is_err());
        let mut non_integer = body.clone();
        non_integer["max_turns"] = json!("7");
        assert!(verify_task_assign_signature(&non_integer, &key).is_err());
        let mut as_null = body;
        as_null["max_turns"] = Value::Null;
        assert!(verify_task_assign_signature(&as_null, &key).is_err());
    }

    #[test]
    fn confirm_is_public_and_stable() {
        assert_eq!(remove_confirm("p", "n", "gvx", 2).len(), 16);
        assert_ne!(
            remove_confirm("p", "n", "gvx", 2),
            remove_confirm("p", "n", "gvx", 3)
        );
    }

    #[test]
    fn scale_command_control_domain_matches_scheduler_contract() {
        let unsigned = json!({
            "command_id": "sc_0123456789abcdef01234567",
            "backend_id": "gvx-win-amd64",
            "revision": 37,
            "target_slots": 3,
            "max_slots": 6,
            "reason": "auto:load_low"
        });
        let mid = "m_scale1";
        let ts = 1765000000000i64;
        let domain = control_signing_domain("scale.command", mid, ts, &unsigned).unwrap();
        assert_eq!(
            domain,
            "scale.command|m_scale1|1765000000000|{\"backend_id\":\"gvx-win-amd64\",\"command_id\":\"sc_0123456789abcdef01234567\",\"max_slots\":6,\"reason\":\"auto:load_low\",\"revision\":37,\"target_slots\":3}"
        );
        let sig = sign_bytes(&seed(), domain.as_bytes()).unwrap();
        assert_eq!(
            sig,
            "34ace64a2947efcc8b7fb898ac43057c6acceef0e24c515a0a17d489889635f4ad51aae9ebef0b9049821846628a14b12792e9c454c801a6cd99ccc4d87ef50d"
        );
        let key = signing_public_key_hex(&seed()).unwrap();
        let mut body = unsigned;
        body["sig"] = json!(sig);
        verify_control_signature("scale.command", mid, ts, &body, &key).unwrap();
        verify_control_signature("backend.activate", mid, ts, &body, &key).unwrap_err();
        body["target_slots"] = json!(4);
        assert!(verify_control_signature("scale.command", mid, ts, &body, &key).is_err());
    }
}
