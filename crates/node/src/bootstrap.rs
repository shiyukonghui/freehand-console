use crate::storage::RuntimePaths;
use crate::trust::{
    ConnectionFile, TrustedKeys, load_connection, load_or_create_node_id, read_api_key,
    save_trusted_keys, trusted_matches,
};
use crate::wss;
use fh_protocol::messages::HelloAck;
use fh_protocol::sign::fingerprint;

pub struct TrustPreview {
    pub connection: ConnectionFile,
    pub ack: HelloAck,
    pub scheduler_fp: String,
    pub task_fp: String,
}

/// One-shot handshake used by `fh-console trust`. It never sends a business
/// frame and this function does not persist pins; the caller must explicitly
/// confirm and call commit_trust.
pub async fn probe_trust(paths: &RuntimePaths, now_ms: i64) -> Result<TrustPreview, String> {
    probe_trust_with_root(paths, now_ms, None).await
}

/// One-shot handshake with the normal verified trust store plus one optional
/// DER root certificate. The extra root only adds a trust anchor; certificate
/// chain and hostname verification stay enabled.
pub async fn probe_trust_with_root(
    paths: &RuntimePaths,
    now_ms: i64,
    extra_root_der: Option<&[u8]>,
) -> Result<TrustPreview, String> {
    let connection = load_connection(paths)?.ok_or_else(|| {
        "scheduler is not configured; run `fh-console config set` first".to_owned()
    })?;
    let api_key = read_api_key(paths)?;
    let node_id = load_or_create_node_id(paths)?;
    let handshake = wss::handshake_with_root(
        &connection.scheduler_url,
        &api_key,
        &node_id,
        now_ms,
        extra_root_der,
    )
    .await?;
    let mut socket = handshake.connection;
    let ack = handshake.ack;
    if let Some(existing) = &connection.trusted {
        trusted_matches(existing, &ack)?;
    }
    let scheduler_fp = fingerprint(&ack.scheduler_pub).map_err(|error| error.to_string())?;
    let task_fp = fingerprint(&ack.task_pub).map_err(|error| error.to_string())?;
    socket.close().await;
    Ok(TrustPreview {
        connection,
        ack,
        scheduler_fp,
        task_fp,
    })
}

pub fn commit_trust(
    paths: &RuntimePaths,
    preview: &TrustPreview,
    now_ms: i64,
) -> Result<TrustedKeys, String> {
    save_trusted_keys(paths, &preview.connection, &preview.ack, now_ms)
}
