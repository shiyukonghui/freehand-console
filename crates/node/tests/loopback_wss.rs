//! Real rungvx loopback E2E. Run with:
//!   FH_LOOPBACK_REAL_E2E=1 FH_LOOPBACK_RUNGVX=<rungvx.exe>
//!   FH_LOOPBACK_IMAGE=<fmbprobe.tar> FH_LOOPBACK_WORKLOAD=<freehand-mbt.exe>
//!   TOKENPLUS_API_KEY=<key>
//!   cargo test -p fh-node --test loopback_wss -- --ignored --nocapture
//!
//! The test uses a real TLS WSS scheduler, the real rungvx binary and the real
//! freehand-mbt workload. The model key is only sent in model.credential and is
//! never printed or persisted by the test or by fh-node.

use fh_node::backend::{BackendStore, sha256_file};
use fh_node::bootstrap::{commit_trust, probe_trust_with_root};
use fh_node::runtime::{NodeOptions, run_node_with_options};
use fh_node::snapshot::read_snapshot;
use fh_node::storage::{RuntimePaths, safe_join};
use fh_node::trust::{load_connection, save_connection, save_trusted_keys};
use fh_protocol::frame::{Frame, FrameKind, fresh_mid, parse_frame};
use fh_protocol::manifest::{Artifact, Manifest, ModelConfig};
use fh_protocol::messages::{HelloAck, TaskAck};
use fh_protocol::sign::{sign_bytes, signing_public_key_hex, task_assign_domain};
use fh_task::TaskSigner;
use futures_util::{SinkExt, StreamExt};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::{WebSocketStream, accept_hdr_async};

const CONN_ID: &str = "conn-loopback";
const CONN_API_KEY: &str = "loopback-connection-key";
const MODEL_API_BASE: &str = "https://api.tokenplus.cn/v1";
const MODEL_NAME: &str = "teleai/xing4.1-preview:free";
const MODEL_PROVIDER: &str = "openai-responses";
const MODEL_KEY_ENV: &str = "TOKENPLUS_API_KEY";
const UPLOAD_TOKEN: &str = "upload-loopback-token";
const FRAME_TIMEOUT: Duration = Duration::from_secs(120);
const TASK_DEADLINE_MS: i64 = 120_000;

type ServerSocket = WebSocketStream<TlsStream<TcpStream>>;

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn safe_component(value: &str) -> String {
    let digest = fh_protocol::sign::sha256_hex(value.as_bytes());
    hex::encode(&digest.as_bytes()[..16])
}

#[derive(Clone)]
struct TestTls {
    root_der: Vec<u8>,
    acceptor: TlsAcceptor,
}

#[allow(deprecated)] // ring provider is pinned to match the node TLS client
fn test_tls() -> TestTls {
    let key = rcgen::KeyPair::generate().expect("generate test key");
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("cert params");
    params
        .subject_alt_names
        .push(rcgen::SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    let cert = params.self_signed(&key).expect("self signed certificate");
    let cert_der = cert.der().clone();
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()));
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![cert_der.clone()], key_der)
        .expect("server certificate");
    TestTls {
        root_der: cert_der.to_vec(),
        acceptor: TlsAcceptor::from(Arc::new(config)),
    }
}

struct WssScheduler {
    url: String,
    connections: mpsc::UnboundedReceiver<ServerSocket>,
}

async fn start_scheduler(acceptor: TlsAcceptor, expected_auth: &'static str) -> WssScheduler {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind WSS");
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                break;
            };
            let acceptor = acceptor.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let ws = accept_hdr_async(tls, move |req: &Request, response: Response| {
                    let ok = req
                        .headers()
                        .get("authorization")
                        .and_then(|value| value.to_str().ok())
                        .is_some_and(|value| value == expected_auth);
                    if ok {
                        Ok(response)
                    } else {
                        Err(ErrorResponse::new(Some("unauthorized".to_owned())))
                    }
                })
                .await;
                if let Ok(ws) = ws {
                    let _ = tx.send(ws);
                }
            });
        }
    });
    WssScheduler {
        url: format!("wss://127.0.0.1:{port}/ws"),
        connections: rx,
    }
}

async fn send_frame(ws: &mut ServerSocket, frame: Frame) {
    let bytes = frame.encode().expect("encode frame");
    let text = String::from_utf8(bytes).expect("UTF-8 frame");
    ws.send(Message::Text(text.into()))
        .await
        .expect("send frame");
}

async fn recv_frame(ws: &mut ServerSocket) -> Frame {
    tokio::time::timeout(FRAME_TIMEOUT, async {
        loop {
            match ws.next().await.expect("socket closed").expect("ws error") {
                Message::Text(text) => return parse_frame(text.as_bytes()).expect("parse frame"),
                Message::Ping(payload) => {
                    ws.send(Message::Pong(payload)).await.expect("send pong");
                }
                Message::Pong(_) => continue,
                Message::Close(_) => panic!("socket closed while waiting for frame"),
                other => panic!("unexpected websocket message: {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for frame")
}

fn response(kind: FrameKind, body: Value) -> Frame {
    Frame::new(kind, fresh_mid(), now_ms(), None, body)
}

async fn recv_kind(ws: &mut ServerSocket, kind: FrameKind) -> Frame {
    loop {
        let frame = recv_frame(ws).await;
        if matches!(
            frame.frame_kind(),
            Some(FrameKind::CapacityUpdate | FrameKind::LeaseRenew)
        ) {
            continue;
        }
        assert_eq!(
            frame.frame_kind(),
            Some(kind),
            "expected {}, got {} with body {}",
            kind.as_str(),
            frame.kind,
            frame.body
        );
        return frame;
    }
}

async fn accept_client(
    scheduler: &mut WssScheduler,
    scheduler_pub: &str,
    task_pub: &str,
    session_id: &str,
) -> ServerSocket {
    let mut ws = tokio::time::timeout(Duration::from_secs(15), scheduler.connections.recv())
        .await
        .expect("timed out waiting for client connection")
        .expect("scheduler connection channel closed");
    let hello = recv_frame(&mut ws).await;
    assert_eq!(hello.frame_kind(), Some(FrameKind::Hello));
    assert_eq!(hello.body["v"], 1);
    assert!(
        hello.body["node_id"]
            .as_str()
            .is_some_and(|id| id.starts_with("n_"))
    );
    assert!(
        hello.body["caps"]
            .as_array()
            .is_some_and(|caps| caps.iter().any(|c| c == "gvx"))
    );
    send_frame(
        &mut ws,
        response(
            FrameKind::HelloAck,
            json!({
                "session_id": session_id,
                "conn_id": CONN_ID,
                "scheduler_pub": scheduler_pub,
                "task_pub": task_pub,
                "model": null,
                "backend_policy": null,
                "server_ts": now_ms()
            }),
        ),
    )
    .await;
    let pin = recv_frame(&mut ws).await;
    assert_eq!(pin.frame_kind(), Some(FrameKind::TrustPin));
    assert!(
        pin.body["scheduler_fp"]
            .as_str()
            .is_some_and(|v| v.len() == 16)
    );
    assert!(pin.body["task_fp"].as_str().is_some_and(|v| v.len() == 16));
    let first = recv_frame(&mut ws).await;
    let second = recv_frame(&mut ws).await;
    assert_eq!(first.frame_kind(), Some(FrameKind::BackendStatus));
    assert_eq!(second.frame_kind(), Some(FrameKind::CapacityUpdate));
    ws
}

struct RealFixtures {
    rungvx: PathBuf,
    image: PathBuf,
    workload: PathBuf,
    model_key: String,
}

fn real_fixtures() -> RealFixtures {
    if env("FH_LOOPBACK_REAL_E2E").as_deref() != Some("1") {
        panic!("FH_LOOPBACK_REAL_E2E=1 is required for this ignored real E2E test");
    }
    let rungvx = PathBuf::from(env("FH_LOOPBACK_RUNGVX").expect("FH_LOOPBACK_RUNGVX is required"));
    let image = PathBuf::from(env("FH_LOOPBACK_IMAGE").expect("FH_LOOPBACK_IMAGE is required"));
    let workload =
        PathBuf::from(env("FH_LOOPBACK_WORKLOAD").expect("FH_LOOPBACK_WORKLOAD is required"));
    for (label, path) in [
        ("rungvx", &rungvx),
        ("image", &image),
        ("workload", &workload),
    ] {
        assert!(path.is_file(), "{label} does not exist: {}", path.display());
    }
    let model_key = env(MODEL_KEY_ENV).expect("TOKENPLUS_API_KEY is required");
    RealFixtures {
        rungvx,
        image,
        workload,
        model_key,
    }
}

fn artifact(role: &str, name: &str, digest: String, size: u64) -> Artifact {
    Artifact {
        role: role.into(),
        name: name.into(),
        digest,
        size,
        transport: "https".into(),
        meta: None,
    }
}

fn template_config() -> Vec<u8> {
    serde_json::to_vec(&json!({"workdir": "/session"})).unwrap()
}

fn template_prompt() -> Vec<u8> {
    b"You are a test agent. Reply with exactly one word: READY\n".to_vec()
}

fn build_real_manifest(seed: &str, fixtures: &RealFixtures) -> (Manifest, Value) {
    let (rungvx_digest, rungvx_size) = sha256_file(&fixtures.rungvx).unwrap();
    let (image_digest, image_size) = sha256_file(&fixtures.image).unwrap();
    let (workload_digest, workload_size) = sha256_file(&fixtures.workload).unwrap();
    let config_bytes = template_config();
    let prompt_bytes = template_prompt();
    let config_digest = format!("sha256:{}", hex::encode(Sha256::digest(&config_bytes)));
    let prompt_digest = format!("sha256:{}", hex::encode(Sha256::digest(&prompt_bytes)));
    let artifacts = vec![
        artifact("rungvx", "rungvx.exe", rungvx_digest, rungvx_size),
        artifact("image", "fmbprobe.tar", image_digest, image_size),
        artifact(
            "workload",
            "freehand-mbt.exe",
            workload_digest,
            workload_size,
        ),
        artifact(
            "template",
            "config.json",
            config_digest,
            config_bytes.len() as u64,
        ),
        artifact(
            "template",
            "prompt.md",
            prompt_digest,
            prompt_bytes.len() as u64,
        ),
    ];
    let mut manifest = Manifest {
        v: 1,
        backend_id: "gvx-test".into(),
        revision: 1,
        kind: "gvx".into(),
        created: 1,
        expires_at: 9_999_999_999_999,
        retired: false,
        artifacts,
        model: ModelConfig {
            api_base: MODEL_API_BASE.into(),
            model: MODEL_NAME.into(),
            provider: MODEL_PROVIDER.into(),
            params: json!({
                "stream": false,
                "reasoning_effort": "high",
                "progress_updates": false,
                "bash_timeout_s": 60,
                "max_turns": 3,
                "request_max_retries": 1,
                "stream_max_retries": 1,
                "keep_reasoning_items": false
            }),
            api_key_env: MODEL_KEY_ENV.into(),
        },
        sig: String::new(),
    };
    let unsigned = manifest.signed_unsigned_json().unwrap();
    manifest.sig = sign_bytes(seed, unsigned.as_bytes()).unwrap();
    let value = serde_json::to_value(&manifest).unwrap();
    (manifest, value)
}

fn seed_runtime(
    paths: &RuntimePaths,
    scheduler_url: &str,
    scheduler_seed: &str,
    scheduler_pub: &str,
    task_pub: &str,
    fixtures: &RealFixtures,
) {
    let now = now_ms();
    save_connection(paths, scheduler_url, CONN_API_KEY, now).unwrap();
    let connection = load_connection(paths).unwrap().unwrap();
    let ack = HelloAck {
        session_id: "seed".into(),
        conn_id: CONN_ID.into(),
        scheduler_pub: scheduler_pub.into(),
        task_pub: task_pub.into(),
        model: Value::Null,
        backend_policy: Value::Null,
        server_ts: now,
    };
    save_trusted_keys(paths, &connection, &ack, now).unwrap();
    let (manifest, manifest_value) = build_real_manifest(scheduler_seed, fixtures);
    let mut backend = BackendStore::open(paths).unwrap();
    backend
        .receive_offer(&manifest_value, scheduler_pub)
        .unwrap();
    let staging = backend.staging_dir(1);
    for (role, name, source) in [
        ("rungvx", "rungvx.exe", fixtures.rungvx.as_path()),
        ("image", "fmbprobe.tar", fixtures.image.as_path()),
        ("workload", "freehand-mbt.exe", fixtures.workload.as_path()),
    ] {
        let artifact = manifest.artifact(role, name).unwrap();
        let relative = manifest.artifact_relative_path(artifact).unwrap();
        let dest = safe_join(&staging.join("artifacts"), &relative).unwrap();
        fs::create_dir_all(dest.parent().unwrap()).unwrap();
        fs::copy(source, &dest).unwrap_or_else(|error| {
            panic!("copy {role}:{name} from {}: {error}", source.display())
        });
    }
    let template_root = staging.join("artifacts").join("template");
    fs::create_dir_all(&template_root).unwrap();
    fs::write(template_root.join("config.json"), template_config()).unwrap();
    fs::write(template_root.join("prompt.md"), template_prompt()).unwrap();
    backend.commit("gvx-test", 1, scheduler_pub).unwrap();
    backend
        .activate("gvx-test", 1, scheduler_pub, now, false)
        .unwrap();
    // Verify the derived config is flat and model-authoritative.
    let effective: Value = serde_json::from_slice(
        &fs::read(
            paths
                .backend_dir()
                .join("revisions/1/effective/config.json"),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(effective["model"], MODEL_NAME);
    assert_eq!(effective["api_base"], MODEL_API_BASE);
    assert_eq!(effective["provider"], MODEL_PROVIDER);
    assert_eq!(effective["api_key_env"], MODEL_KEY_ENV);
    assert_eq!(effective["workdir"], "/session");
    assert_eq!(effective["reasoning_effort"], "high");
    assert_eq!(effective["max_turns"], 3);
    assert!(effective.get("params").is_none());
}

fn seed_connection_only(
    paths: &RuntimePaths,
    scheduler_url: &str,
    scheduler_pub: &str,
    task_pub: &str,
) {
    let now = now_ms();
    save_connection(paths, scheduler_url, CONN_API_KEY, now).unwrap();
    let connection = load_connection(paths).unwrap().unwrap();
    let ack = HelloAck {
        session_id: "seed".into(),
        conn_id: CONN_ID.into(),
        scheduler_pub: scheduler_pub.into(),
        task_pub: task_pub.into(),
        model: Value::Null,
        backend_policy: Value::Null,
        server_ts: now,
    };
    save_trusted_keys(paths, &connection, &ack, now).unwrap();
}

struct UploadCapture {
    path: String,
    authorization: Option<String>,
    body: Vec<u8>,
}

struct UploadServer {
    base_url: String,
    captures: mpsc::UnboundedReceiver<UploadCapture>,
}

async fn start_upload_server(acceptor: TlsAcceptor) -> UploadServer {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind upload server");
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                break;
            };
            let acceptor = acceptor.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                let Ok(mut stream) = acceptor.accept(tcp).await else {
                    return;
                };
                if let Some(capture) = read_http_upload(&mut stream).await {
                    let _ = tx.send(capture);
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                } else {
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                }
                let _ = stream.shutdown().await;
            });
        }
    });
    UploadServer {
        base_url: format!("https://127.0.0.1:{port}"),
        captures: rx,
    }
}

async fn read_http_upload(stream: &mut TlsStream<TcpStream>) -> Option<UploadCapture> {
    let mut buffer = Vec::new();
    let mut temp = [0u8; 4096];
    let header_end = loop {
        let read = stream.read(&mut temp).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&temp[..read]);
        if let Some(pos) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        if buffer.len() > 64 * 1024 {
            return None;
        }
    };
    let header_text = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next()?;
    let mut request_parts = request_line.split_whitespace();
    if request_parts.next()? != "PUT" {
        return None;
    }
    let path = request_parts.next()?.to_owned();
    let mut content_length = 0usize;
    let mut authorization = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim();
            if name == "content-length" {
                content_length = value.parse().ok()?;
            } else if name == "authorization" {
                authorization = Some(value.to_owned());
            }
        }
    }
    if authorization.as_deref() != Some(&format!("Bearer {UPLOAD_TOKEN}")) {
        return None;
    }
    let mut body = buffer[header_end..].to_vec();
    while body.len() < content_length {
        let read = stream.read(&mut temp).await.ok()?;
        if read == 0 {
            return None;
        }
        body.extend_from_slice(&temp[..read]);
    }
    body.truncate(content_length);
    Some(UploadCapture {
        path,
        authorization,
        body,
    })
}

fn assign_frame(
    task_seed: &str,
    task_id: &str,
    request_id: &str,
    envelope: &str,
    gateway_key: &str,
    now: i64,
) -> Frame {
    let domain = task_assign_domain(
        task_id,
        "gvx-test",
        1,
        CONN_ID,
        envelope,
        gateway_key,
        now,
        TASK_DEADLINE_MS,
        request_id,
    );
    let sig = sign_bytes(task_seed, domain.as_bytes()).unwrap();
    Frame::new(
        FrameKind::TaskAssign,
        fresh_mid(),
        now,
        None,
        json!({
            "task_id": task_id,
            "request_id": request_id,
            "backend_id": "gvx-test",
            "revision": 1,
            "conn_id": CONN_ID,
            "envelope": envelope,
            "gateway_key": gateway_key,
            "deadline_ms": TASK_DEADLINE_MS,
            "sig": sig,
            "ts": now
        }),
    )
}

fn task_ack(task_id: &str, request_id: &str) -> Frame {
    response(
        FrameKind::TaskAck,
        serde_json::to_value(TaskAck {
            task_id: task_id.into(),
            request_id: request_id.into(),
            reason: None,
        })
        .unwrap(),
    )
}

async fn wait_for_outbox_empty(paths: &RuntimePaths) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(Some(snapshot)) = read_snapshot(paths)
            && snapshot.pending_outbox == 0
        {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            let snapshot = read_snapshot(paths).unwrap();
            panic!("outbox was not cleared: {snapshot:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires FH_LOOPBACK_REAL_E2E=1, FH_LOOPBACK_RUNGVX, FH_LOOPBACK_IMAGE, FH_LOOPBACK_WORKLOAD and TOKENPLUS_API_KEY"]
async fn loopback_wss_handshake_task_upload_and_reconnect_with_real_rungvx() {
    let fixtures = real_fixtures();
    let dir = tempfile::tempdir().unwrap();
    let paths = RuntimePaths::new(dir.path());
    paths.ensure_layout().unwrap();
    let tls = test_tls();
    let mut scheduler =
        start_scheduler(tls.acceptor.clone(), "Bearer loopback-connection-key").await;
    let mut uploads = start_upload_server(tls.acceptor.clone()).await;
    let scheduler_seed = hex::encode([11u8; 32]);
    let task_seed = hex::encode([12u8; 32]);
    let scheduler_pub = signing_public_key_hex(&scheduler_seed).unwrap();
    let task_pub = signing_public_key_hex(&task_seed).unwrap();
    seed_runtime(
        &paths,
        &scheduler.url,
        &scheduler_seed,
        &scheduler_pub,
        &task_pub,
        &fixtures,
    );
    let node = tokio::spawn(run_node_with_options(
        paths.clone(),
        NodeOptions {
            extra_root_der: Some(tls.root_der.clone()),
            executor: None, // real one-shot rungvx driver
            ..NodeOptions::default()
        },
    ));
    // 1) Real TLS WebSocket handshake with Bearer validation in the server.
    let mut ws = accept_client(&mut scheduler, &scheduler_pub, &task_pub, "session-1").await;
    let now = now_ms();
    send_frame(
        &mut ws,
        response(FrameKind::LeaseRenew, json!({"expires_at": now + 180_000})),
    )
    .await;
    let lease_ack = recv_kind(&mut ws, FrameKind::LeaseRenewAck).await;
    assert_eq!(lease_ack.body["expires_at"], now + 180_000);
    send_frame(
        &mut ws,
        Frame::new(
            FrameKind::ModelCredential,
            fresh_mid(),
            now,
            None,
            json!({
                "api_key_env": MODEL_KEY_ENV,
                "value": fixtures.model_key,
                "expires_at": now + 300_000
            }),
        ),
    )
    .await;

    // 2) Sign the inner FHSP v1 envelope with the gateway key passed to the
    //    real freehand-mbt workload through rungvx.
    let gateway_seed = hex::encode([13u8; 32]);
    let gateway = TaskSigner::from_seed(&gateway_seed).unwrap();
    let gateway_pub = gateway.public_key_hex();
    let envelope = gateway
        .issue(
            "t_real_1".into(),
            now,
            hex::encode([14u8; 16]),
            "Reply with exactly one word: READY".into(),
        )
        .to_line()
        .unwrap();
    let request_id = "r_real_1";
    send_frame(
        &mut ws,
        assign_frame(
            &task_seed,
            "t_real_1",
            request_id,
            &envelope,
            &gateway_pub,
            now,
        ),
    )
    .await;
    let accepted = recv_kind(&mut ws, FrameKind::TaskAccepted).await;
    assert_eq!(accepted.body["task_id"], "t_real_1");
    assert_eq!(accepted.body["request_id"], request_id);
    assert!(
        accepted.body["sandbox"]
            .as_str()
            .is_some_and(|s| s.starts_with("slot-"))
    );
    let started = recv_kind(&mut ws, FrameKind::TaskStarted).await;
    assert_eq!(started.body["task_id"], "t_real_1");
    let finished = recv_kind(&mut ws, FrameKind::TaskFinished).await;
    let finished_mid = finished.mid.clone();
    let finished_ts = finished.ts;
    let session_dir = paths
        .sessions_dir()
        .join(safe_component("t_real_1"))
        .join(safe_component(request_id));
    let terminal_text = finished.body["terminal_line"].as_str().unwrap_or_else(|| {
        let stderr = fs::read_to_string(session_dir.join(".state/host-stderr.log"))
            .unwrap_or_else(|_| "<host-stderr.log missing>".into());
        let stdout = fs::read_to_string(session_dir.join(".state/host-stdout.log"))
            .unwrap_or_else(|_| "<host-stdout.log missing>".into());
        let effective = fs::read_to_string(
            paths
                .backend_dir()
                .join("revisions/1/effective/config.json"),
        )
        .unwrap_or_else(|_| "<effective config missing>".into());
        panic!(
            "real rungvx task produced no terminal line: body={} stderr={stderr} stdout={stdout} effective={effective}",
            finished.body
        )
    });
    let terminal: Value = serde_json::from_str(terminal_text).expect("terminal line is JSON");
    assert_eq!(terminal["id"], "t_real_1");
    assert_eq!(terminal["kind"], "result");
    assert_eq!(terminal["status"], "done");
    assert_eq!(terminal["summary"], "READY");
    assert_eq!(finished.body["task_id"], "t_real_1");
    assert_eq!(finished.body["envelope_id"], "t_real_1");
    assert_eq!(finished.body["exit_code"], 0);
    assert_eq!(finished.body["result_head"], "# done");
    assert_eq!(finished.body["meta"]["status"], "done");
    assert!(
        finished.body["meta"]["model_calls"]
            .as_u64()
            .is_some_and(|n| n >= 1)
    );
    assert!(finished.body["elapsed_ms"].as_u64().unwrap_or(0) > 0);
    let artifacts = finished.body["artifacts"].as_array().unwrap().clone();
    assert_eq!(artifacts.len(), 3);
    assert!(
        artifacts
            .iter()
            .all(|a| !a["path"].as_str().unwrap().contains(":\\"))
    );

    // 3) Artifact upload goes straight to the local HTTPS endpoint with Bearer.
    let upload_grant = response(
        FrameKind::UploadGrant,
        json!({
            "task_id": "t_real_1",
            "request_id": request_id,
            "artifacts": artifacts.iter().map(|a| {
                let role = a["role"].as_str().unwrap();
                json!({
                    "role": role,
                    "url": format!("{}/upload/{role}", uploads.base_url),
                    "token": UPLOAD_TOKEN,
                    "expires_at": now + 120_000,
                    "digest": a["digest"]
                })
            }).collect::<Vec<_>>()
        }),
    );
    send_frame(&mut ws, upload_grant).await;
    let mut uploaded_roles = Vec::new();
    for _ in 0..artifacts.len() {
        let uploaded = recv_kind(&mut ws, FrameKind::ArtifactUploaded).await;
        assert_eq!(uploaded.body["status"], "ok");
        assert_eq!(uploaded.body["task_id"], "t_real_1");
        uploaded_roles.push(uploaded.body["role"].as_str().unwrap().to_owned());
    }
    uploaded_roles.sort();
    assert_eq!(uploaded_roles, vec!["journal", "meta", "result"]);
    let mut captured = Vec::new();
    for _ in 0..3 {
        captured.push(
            tokio::time::timeout(Duration::from_secs(10), uploads.captures.recv())
                .await
                .expect("timed out waiting for HTTPS upload")
                .expect("upload capture channel closed"),
        );
    }
    captured.sort_by(|a, b| a.path.cmp(&b.path));
    assert!(
        captured
            .iter()
            .all(|c| { c.authorization.as_deref() == Some("Bearer upload-loopback-token") })
    );
    let result_upload = captured
        .iter()
        .find(|c| c.path == "/upload/result")
        .expect("result upload");
    assert!(result_upload.body.starts_with(b"# done"));
    let meta_upload = captured
        .iter()
        .find(|c| c.path == "/upload/meta")
        .expect("meta upload");
    let uploaded_meta: Value = serde_json::from_slice(&meta_upload.body).unwrap();
    assert_eq!(uploaded_meta["status"], "done");
    assert!(
        uploaded_meta["model_calls"]
            .as_u64()
            .is_some_and(|n| n >= 1)
    );
    let journal_upload = captured
        .iter()
        .find(|c| c.path == "/upload/journal")
        .expect("journal upload");
    assert!(!journal_upload.body.is_empty());

    // 4) Drop the connection WITHOUT task.ack. Reconnect must resend the exact
    //    terminal frame with its original mid/ts/body and resent=true.
    ws.close(None).await.unwrap();
    drop(ws);
    let mut ws = accept_client(&mut scheduler, &scheduler_pub, &task_pub, "session-2").await;
    let resent = recv_kind(&mut ws, FrameKind::TaskFinished).await;
    assert_eq!(resent.mid, finished_mid);
    assert_eq!(resent.ts, finished_ts);
    assert_eq!(resent.resent, Some(true));
    assert_eq!(resent.body, finished.body);
    assert_eq!(resent.body["task_id"], "t_real_1");
    send_frame(&mut ws, task_ack("t_real_1", request_id)).await;
    wait_for_outbox_empty(&paths).await;

    let snapshot = read_snapshot(&paths).unwrap().unwrap();
    assert_eq!(snapshot.connection.state, "connected");
    assert_eq!(snapshot.active.as_ref().unwrap().revision, 1);
    assert_eq!(snapshot.pending_outbox, 0);

    node.abort();
    let _ = node.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn loopback_wss_reconnect_isolates_reused_inbound_mid_by_session() {
    let dir = tempfile::tempdir().unwrap();
    let paths = RuntimePaths::new(dir.path());
    paths.ensure_layout().unwrap();
    let tls = test_tls();
    let mut scheduler =
        start_scheduler(tls.acceptor.clone(), "Bearer loopback-connection-key").await;
    let scheduler_seed = hex::encode([21u8; 32]);
    let task_seed = hex::encode([22u8; 32]);
    let scheduler_pub = signing_public_key_hex(&scheduler_seed).unwrap();
    let task_pub = signing_public_key_hex(&task_seed).unwrap();
    seed_connection_only(&paths, &scheduler.url, &scheduler_pub, &task_pub);
    let node = tokio::spawn(run_node_with_options(
        paths.clone(),
        NodeOptions {
            extra_root_der: Some(tls.root_der.clone()),
            executor: None,
            ..NodeOptions::default()
        },
    ));

    let lease_mid = "m_n_reconnect_1";
    let offer_mid = "m_n_reconnect_2";
    let now = now_ms();
    let mut ws = accept_client(&mut scheduler, &scheduler_pub, &task_pub, "session-1").await;
    let first_lease = Frame::new(
        FrameKind::LeaseRenew,
        lease_mid.into(),
        now,
        None,
        json!({"expires_at": now + 60_000}),
    );
    send_frame(&mut ws, first_lease.clone()).await;
    let lease_ack = recv_kind(&mut ws, FrameKind::LeaseRenewAck).await;
    assert_eq!(lease_ack.body["expires_at"], now + 60_000);
    send_frame(
        &mut ws,
        Frame::new(
            FrameKind::BackendOffer,
            offer_mid.into(),
            now,
            None,
            json!({
                "manifest": {"backend_id": "gvx-live-0001", "revision": 1},
                "inline": null
            }),
        ),
    )
    .await;
    let rejected = recv_kind(&mut ws, FrameKind::BackendReject).await;
    assert_eq!(rejected.body["backend_id"], "gvx-live-0001");

    // Same session: an exact retransmission replays the cached response.
    send_frame(&mut ws, first_lease).await;
    let replay = recv_kind(&mut ws, FrameKind::LeaseRenewAck).await;
    assert_eq!(replay.resent, Some(true));
    assert_eq!(replay.body["expires_at"], now + 60_000);

    // Reconnect the same runtime directory in a new scheduler session.
    ws.close(None).await.unwrap();
    drop(ws);
    let mut ws = accept_client(&mut scheduler, &scheduler_pub, &task_pub, "session-2").await;
    let later = now_ms();
    send_frame(
        &mut ws,
        Frame::new(
            FrameKind::LeaseRenew,
            lease_mid.into(),
            later,
            None,
            json!({"expires_at": later + 120_000}),
        ),
    )
    .await;
    let lease_ack = recv_kind(&mut ws, FrameKind::LeaseRenewAck).await;
    assert_eq!(lease_ack.body["expires_at"], later + 120_000);
    send_frame(
        &mut ws,
        Frame::new(
            FrameKind::BackendOffer,
            offer_mid.into(),
            later,
            None,
            json!({
                "manifest": {"backend_id": "gvx-live-0002", "revision": 2},
                "inline": null
            }),
        ),
    )
    .await;
    let rejected = recv_kind(&mut ws, FrameKind::BackendReject).await;
    assert_eq!(rejected.body["backend_id"], "gvx-live-0002");

    let capacity = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = recv_frame(&mut ws).await;
            if frame.frame_kind() == Some(FrameKind::CapacityUpdate) {
                return frame;
            }
        }
    })
    .await
    .expect("timed out waiting for capacity update after reconnect");
    assert!(
        capacity.body["node_id"]
            .as_str()
            .is_some_and(|id| id.starts_with("n_"))
    );
    assert!(
        !node.is_finished(),
        "node exited after reconnect: {:?}",
        node.await
    );
    let snapshot = read_snapshot(&paths).unwrap().unwrap();
    assert_eq!(snapshot.connection.state, "connected");

    node.abort();
    let _ = node.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn probe_trust_with_root_uses_extra_anchor_and_only_pins_on_commit() {
    let dir = tempfile::tempdir().unwrap();
    let paths = RuntimePaths::new(dir.path());
    let tls = test_tls();
    let other_tls = test_tls();
    let mut scheduler =
        start_scheduler(tls.acceptor.clone(), "Bearer loopback-connection-key").await;
    let scheduler_seed = hex::encode([31u8; 32]);
    let task_seed = hex::encode([32u8; 32]);
    let scheduler_pub = signing_public_key_hex(&scheduler_seed).unwrap();
    let task_pub = signing_public_key_hex(&task_seed).unwrap();
    let expected_scheduler_fp = fh_protocol::sign::fingerprint(&scheduler_pub).unwrap();
    let expected_task_fp = fh_protocol::sign::fingerprint(&task_pub).unwrap();
    save_connection(&paths, &scheduler.url, CONN_API_KEY, now_ms()).unwrap();

    // A different self-signed root must not be trusted, and system roots do not
    // trust the test CA either.
    let rejected = match probe_trust_with_root(&paths, now_ms(), Some(&other_tls.root_der)).await {
        Ok(_) => panic!("unexpectedly trusted a different self-signed root"),
        Err(error) => error,
    };
    assert!(
        rejected.contains("scheduler connection failed"),
        "unexpected TLS rejection: {rejected}"
    );

    let probe_paths = paths.clone();
    let probe_root = tls.root_der.clone();
    let probe = tokio::spawn(async move {
        probe_trust_with_root(&probe_paths, now_ms(), Some(&probe_root)).await
    });
    let mut ws = tokio::time::timeout(Duration::from_secs(15), scheduler.connections.recv())
        .await
        .expect("timed out waiting for probe connection")
        .expect("scheduler connection channel closed");
    let hello = recv_frame(&mut ws).await;
    assert_eq!(hello.frame_kind(), Some(FrameKind::Hello));
    send_frame(
        &mut ws,
        response(
            FrameKind::HelloAck,
            json!({
                "session_id": "probe-session",
                "conn_id": CONN_ID,
                "scheduler_pub": scheduler_pub,
                "task_pub": task_pub,
                "model": null,
                "backend_policy": null,
                "server_ts": now_ms()
            }),
        ),
    )
    .await;
    let preview = probe.await.unwrap().unwrap();
    assert_eq!(preview.scheduler_fp, expected_scheduler_fp);
    assert_eq!(preview.task_fp, expected_task_fp);
    assert!(preview.connection.trusted.is_none());
    assert!(load_connection(&paths).unwrap().unwrap().trusted.is_none());

    commit_trust(&paths, &preview, now_ms()).unwrap();
    assert!(load_connection(&paths).unwrap().unwrap().trusted.is_some());
    drop(ws);

    // Once pinned, the probe still requires the extra root and validates the
    // pinned keys returned by the scheduler.
    let probe_paths = paths.clone();
    let probe_root = tls.root_der.clone();
    let probe = tokio::spawn(async move {
        probe_trust_with_root(&probe_paths, now_ms(), Some(&probe_root)).await
    });
    let mut ws = tokio::time::timeout(Duration::from_secs(15), scheduler.connections.recv())
        .await
        .expect("timed out waiting for pinned probe connection")
        .expect("scheduler connection channel closed");
    let hello = recv_frame(&mut ws).await;
    assert_eq!(hello.frame_kind(), Some(FrameKind::Hello));
    send_frame(
        &mut ws,
        response(
            FrameKind::HelloAck,
            json!({
                "session_id": "probe-session-2",
                "conn_id": CONN_ID,
                "scheduler_pub": scheduler_pub,
                "task_pub": task_pub,
                "model": null,
                "backend_policy": null,
                "server_ts": now_ms()
            }),
        ),
    )
    .await;
    let pinned_preview = probe.await.unwrap().unwrap();
    assert!(pinned_preview.connection.trusted.is_some());
}
