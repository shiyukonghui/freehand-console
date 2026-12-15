use crate::backend::{BackendStore, artifact_paths};
use crate::credentials::CredentialStore;
use crate::driver::{RunCapture, TaskDriverConfig, TaskSpec};
use crate::outbox::{Outbox, ProcessedInbound, RequestFence, body_hash, resent};
use crate::pool::{ExecutorPool, ScalePolicy};
use crate::remove::{PLAN_TTL_MS, REMOVE_GRACE_MS, RemovePlan, RemoveStore};
use crate::snapshot::{ConnectionSnapshot, StatusSnapshot};
use crate::storage::{NodeLock, RuntimePaths, directory_bytes};
use crate::tasks::{
    TaskRecord, TaskStore, artifact_session_path, collect_artifacts, contains_credential,
    session_digest,
};
use crate::transfer::{DownloadErrorKind, build_client_with_root, fetch_artifact};
use crate::trust::{load_connection, load_or_create_node_id, read_api_key, trusted_matches};
use crate::wss::{self, Received, WsReceiver, WsSender};
use fh_protocol::frame::{Frame, FrameKind, fresh_mid, validate_freshness};
use fh_protocol::messages::*;
use fh_protocol::secret::SecretString;
use fh_protocol::sign::{remove_confirm, verify_control_signature, verify_task_assign_signature};
use serde_json::{Value, json};
use sha2::Digest;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, oneshot};

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn safe_component(value: &str) -> String {
    hex::encode(&fh_protocol::sign::sha256_hex(value.as_bytes()).as_bytes()[..16])
}

#[derive(Debug)]
enum WorkerEvent {
    Download {
        backend_id: String,
        revision: u64,
        role: String,
        name: String,
        elapsed_ms: u64,
        result: Result<u64, (DownloadErrorKind, String)>,
    },
    TaskStarted {
        task_id: String,
    },
    TaskDone {
        task_id: String,
        request_id: String,
        slot_id: String,
        session_dir: String,
        result: Result<RunCapture, String>,
    },
    Upload {
        task_id: String,
        role: String,
        digest: String,
        ok: bool,
    },
}

/// Programmatic options for embedding and tests. The default uses native TLS
/// roots and the real one-shot rungvx executor; extra roots only add trusted
/// anchors and never disable verification.
#[derive(Clone, Default)]
pub struct NodeOptions {
    pub extra_root_der: Option<Vec<u8>>,
    pub executor: Option<Arc<dyn TaskExecutor>>,
}

pub trait TaskExecutor: Send + Sync {
    fn run(
        &self,
        config: TaskDriverConfig,
        spec: TaskSpec,
        cancel: oneshot::Receiver<()>,
        on_started: Option<Box<dyn FnOnce() + Send>>,
    ) -> Pin<Box<dyn Future<Output = Result<RunCapture, String>> + Send + 'static>>;
}

struct RealTaskExecutor;

impl TaskExecutor for RealTaskExecutor {
    fn run(
        &self,
        config: TaskDriverConfig,
        spec: TaskSpec,
        cancel: oneshot::Receiver<()>,
        on_started: Option<Box<dyn FnOnce() + Send>>,
    ) -> Pin<Box<dyn Future<Output = Result<RunCapture, String>> + Send + 'static>> {
        Box::pin(async move { crate::driver::run_task(&config, spec, cancel, on_started).await })
    }
}

pub async fn run_node(paths: RuntimePaths) -> Result<(), String> {
    run_node_with_options(paths, NodeOptions::default()).await
}

pub async fn run_node_with_options(
    paths: RuntimePaths,
    options: NodeOptions,
) -> Result<(), String> {
    let _lock = NodeLock::acquire(&paths)?;
    let supervisor = Supervisor::open_with_options(paths, options).await?;
    supervisor.run().await
}

struct Supervisor {
    paths: RuntimePaths,
    node_id: String,
    snapshot: StatusSnapshot,
    backend: BackendStore,
    pool: ExecutorPool,
    tasks: TaskStore,
    outbox: Outbox,
    fences: RequestFence,
    removes: RemoveStore,
    processed: ProcessedInbound,
    creds: CredentialStore,
    worker_tx: mpsc::UnboundedSender<WorkerEvent>,
    worker_rx: mpsc::UnboundedReceiver<WorkerEvent>,
    conn_id: String,
    scheduler_pub: String,
    task_pub: String,
    lease_expires_at: Option<i64>,
    draining: bool,
    cancels: HashMap<String, oneshot::Sender<()>>,
    cancel_requested: HashSet<String>,
    policy: ScalePolicy,
    http: reqwest::Client,
    last_lease_request_ms: i64,
    tls_root: Option<Vec<u8>>,
    executor: Arc<dyn TaskExecutor>,
    downloads: HashMap<(String, u64), DownloadTracker>,
}

#[derive(Default)]
struct DownloadTracker {
    pending: usize,
    downloaded: Vec<DownloadedArtifact>,
}

enum LoopOutcome {
    Disconnected,
    Drain,
}

impl Supervisor {
    #[cfg(test)]
    async fn open(paths: RuntimePaths) -> Result<Self, String> {
        Self::open_with_options(paths, NodeOptions::default()).await
    }

    async fn open_with_options(paths: RuntimePaths, options: NodeOptions) -> Result<Self, String> {
        paths.ensure_layout()?;
        let node_id = load_or_create_node_id(&paths)?;
        let backend = BackendStore::open(&paths)?;
        let mut pool = ExecutorPool::open(&paths)?;
        let mut tasks = TaskStore::open(&paths)?;
        let mut outbox = Outbox::open(&paths)?;
        let mut fences = RequestFence::open(&paths)?;
        let removes = RemoveStore::open(&paths)?;
        let processed = ProcessedInbound::open(&paths)?;
        let tls_root = options.extra_root_der;
        let http = build_client_with_root(tls_root.as_deref())?;
        let executor: Arc<dyn TaskExecutor> = options
            .executor
            .unwrap_or_else(|| Arc::new(RealTaskExecutor));
        let (worker_tx, worker_rx) = mpsc::unbounded_channel();
        let now = now_ms();
        let interrupted = tasks.recover_interrupted(now)?;
        for record in interrupted {
            if let Some(slot) = &record.slot_id {
                let _ = pool.release(slot, now);
            }
            let artifacts = record
                .session_dir
                .as_deref()
                .map(|dir| collect_artifacts(Path::new(dir)))
                .transpose()?
                .unwrap_or_default();
            let body = TaskFinished {
                task_id: record.task_id.clone(),
                request_id: record.request_id.clone(),
                envelope_id: record.task_id.clone(),
                terminal_line: None,
                exit_code: -1,
                result_head: String::new(),
                meta: None,
                session_digest: session_digest(&artifacts),
                elapsed_ms: record
                    .started_at_ms
                    .map(|start| now.saturating_sub(start).max(0) as u64)
                    .unwrap_or(0),
                artifacts,
            };
            let frame = Frame::new(
                FrameKind::TaskFinished,
                fresh_mid(),
                now,
                None,
                serde_json::to_value(body).map_err(|e| e.to_string())?,
            );
            outbox.put(frame)?;
            fences.fence(&record.request_id, now)?;
        }
        if let Some(active) = backend.active().cloned() {
            let retired = backend
                .record(&active.backend_id, active.revision)
                .is_some_and(|r| r.retired);
            if !retired {
                pool.ensure_baseline(&active.backend_id, active.revision, now)?;
            }
        }
        let snapshot = StatusSnapshot::new(node_id.clone(), now);
        Ok(Self {
            paths,
            node_id,
            snapshot,
            backend,
            pool,
            tasks,
            outbox,
            fences,
            removes,
            processed,
            creds: CredentialStore::new(),
            worker_tx,
            worker_rx,
            conn_id: String::new(),
            scheduler_pub: String::new(),
            task_pub: String::new(),
            lease_expires_at: None,
            draining: false,
            cancels: HashMap::new(),
            cancel_requested: HashSet::new(),
            policy: ScalePolicy::default(),
            http,
            last_lease_request_ms: 0,
            tls_root,
            executor,
            downloads: HashMap::new(),
        })
    }

    fn refresh_snapshot(&mut self, state: &str, detail: Option<String>, retry_at: Option<i64>) {
        let now = now_ms();
        self.snapshot.heartbeat_ms = now;
        self.snapshot.draining = self.draining;
        if self.snapshot.connection.state == state {
            self.snapshot.connection.detail = detail;
            self.snapshot.connection.retry_at_ms = retry_at;
        } else {
            self.snapshot.connection = ConnectionSnapshot {
                state: state.to_owned(),
                detail,
                connected_at_ms: if state == "connected" {
                    Some(now)
                } else {
                    self.snapshot.connection.connected_at_ms
                },
                retry_at_ms: retry_at,
            };
        }
        self.snapshot.lease_expires_at = self.lease_expires_at;
        self.snapshot.active = self.backend.snapshot_active();
        if let Some(active) = &mut self.snapshot.active {
            active.lease_state = if self.lease_expires_at.is_some_and(|until| until > now) {
                "active"
            } else {
                "stale"
            }
            .to_owned();
        }
        self.snapshot.revisions = self.backend.snapshot_revisions();
        self.snapshot.slots = self.pool.snapshot();
        self.snapshot.tasks = self.tasks.snapshot();
        self.snapshot.plans = self.removes.snapshot();
        self.snapshot.pending_outbox = self.outbox.len();
        if let Err(error) = crate::snapshot::write_snapshot(&self.paths, &self.snapshot) {
            eprintln!("status snapshot write failed: {error}");
        }
    }

    async fn run(mut self) -> Result<(), String> {
        let mut attempt: u32 = 0;
        loop {
            if self.draining {
                return self.drain_workers().await;
            }
            let connection = load_connection(&self.paths)?.ok_or_else(|| {
                "scheduler is not configured; run fh-console config set first".to_owned()
            })?;
            let trusted = connection.trusted.clone().ok_or_else(|| {
                "scheduler keys are not pinned; run fh-console trust first".to_owned()
            })?;
            let api_key = read_api_key(&self.paths)?;
            self.refresh_snapshot("connecting", None, None);
            let handshake = wss::handshake_with_root(
                &connection.scheduler_url,
                &api_key,
                &self.node_id,
                now_ms(),
                self.tls_root.as_deref(),
            )
            .await;
            let (mut sender, mut receiver, ack) = match handshake {
                Ok(value) => {
                    if let Err(error) = trusted_matches(&trusted, &value.ack) {
                        self.refresh_snapshot("attention", Some(error.clone()), None);
                        eprintln!("scheduler connection stopped: {error}");
                        return Err(error);
                    }
                    let socket = value.connection;
                    let (sender, receiver) = socket.into_split();
                    (sender, receiver, value.ack)
                }
                Err(error) => {
                    let attention = error.contains("unauthorized")
                        || error.contains("trust_mismatch")
                        || error.contains("401")
                        || error.contains("403");
                    if attention {
                        self.refresh_snapshot("attention", Some(error.clone()), None);
                        return Err(error);
                    }
                    attempt = attempt.saturating_add(1);
                    let delay = backoff_delay(attempt);
                    let retry_at = now_ms().saturating_add(delay.as_millis() as i64);
                    self.refresh_snapshot("backoff", Some(error.clone()), Some(retry_at));
                    eprintln!("scheduler connect failed: {error}; retrying");
                    if self.wait_backoff(delay).await {
                        self.draining = true;
                    }
                    continue;
                }
            };
            attempt = 0;
            self.processed.set_session(&ack.session_id)?;
            self.conn_id = ack.conn_id.clone();
            self.scheduler_pub = trusted.scheduler_pub.clone();
            self.task_pub = trusted.task_pub.clone();
            let now = now_ms();
            let pin = Frame::new(
                FrameKind::TrustPin,
                fresh_mid(),
                now,
                None,
                serde_json::to_value(TrustPin {
                    scheduler_fp: trusted.scheduler_fp.clone(),
                    task_fp: trusted.task_fp.clone(),
                })
                .map_err(|e| e.to_string())?,
            );
            if let Err(error) = sender.send(&pin).await {
                self.refresh_snapshot("backoff", Some(error), None);
                continue;
            }
            self.refresh_snapshot(
                "connected",
                Some(format!("session {}", ack.session_id)),
                None,
            );
            let mut startup = vec![self.backend_status_frame(now), self.capacity_frame(now)];
            let pending: Vec<Frame> = self.outbox.pending().into_iter().cloned().collect();
            for frame in pending {
                startup.push(resent(frame));
            }
            let mut send_failed = false;
            for frame in startup {
                if let Err(error) = sender.send(&frame).await {
                    eprintln!("scheduler send failed: {error}");
                    send_failed = true;
                    break;
                }
            }
            if send_failed {
                continue;
            }
            match self.connected_loop(&mut sender, &mut receiver).await? {
                LoopOutcome::Disconnected => {
                    self.refresh_snapshot("backoff", Some("connection closed".into()), None);
                    attempt = attempt.saturating_add(1);
                    if self.wait_backoff(backoff_delay(attempt)).await {
                        self.draining = true;
                    }
                }
                LoopOutcome::Drain => return self.drain_workers().await,
            }
        }
    }

    /// Wait out reconnect backoff while still persisting worker completions.
    /// Returns true when the operator asked the node to drain.
    async fn wait_backoff(&mut self, delay: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + delay;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            enum Wait {
                Timeout,
                Signal,
                Worker(Option<WorkerEvent>),
            }
            let next = {
                tokio::select! {
                    _ = tokio::time::sleep(remaining) => Wait::Timeout,
                    _ = tokio::signal::ctrl_c() => Wait::Signal,
                    worker = self.worker_rx.recv() => Wait::Worker(worker),
                }
            };
            match next {
                Wait::Timeout => return false,
                Wait::Signal => return true,
                Wait::Worker(Some(event)) => {
                    let _ = self.handle_worker(event).await;
                    self.refresh_snapshot("backoff", None, None);
                }
                Wait::Worker(None) => return false,
            }
        }
    }

    async fn connected_loop(
        &mut self,
        sender: &mut WsSender,
        receiver: &mut WsReceiver,
    ) -> Result<LoopOutcome, String> {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            enum Next {
                Incoming(Result<Received, String>),
                Worker(Option<WorkerEvent>),
                Tick,
                Signal,
            }
            let next = {
                tokio::select! {
                    incoming = receiver.recv() => Next::Incoming(incoming),
                    worker = self.worker_rx.recv() => Next::Worker(worker),
                    _ = ticker.tick() => Next::Tick,
                    _ = tokio::signal::ctrl_c() => Next::Signal,
                }
            };
            match next {
                Next::Signal => {
                    self.draining = true;
                    eprintln!("draining: no new tasks; waiting for running tasks");
                    sender.close().await;
                    return Ok(LoopOutcome::Drain);
                }
                Next::Incoming(Ok(Received::Ping(payload))) => {
                    let _ = sender.send_pong(payload).await;
                }
                Next::Incoming(Ok(Received::Closed)) => return Ok(LoopOutcome::Disconnected),
                Next::Incoming(Ok(Received::Frame(frame))) => {
                    let now = now_ms();
                    if let Err(error) = validate_freshness(&frame, now) {
                        eprintln!("dropped frame: {error}");
                        continue;
                    }
                    let responses = self.handle_frame(frame, now).await?;
                    for response in responses {
                        if let Err(error) = sender.send(&response).await {
                            eprintln!("scheduler send failed: {error}");
                            return Ok(LoopOutcome::Disconnected);
                        }
                    }
                    self.refresh_snapshot("connected", None, None);
                }
                Next::Incoming(Err(error)) => {
                    eprintln!("scheduler receive failed: {error}");
                    return Ok(LoopOutcome::Disconnected);
                }
                Next::Worker(Some(event)) => {
                    let responses = self.handle_worker(event).await;
                    for response in responses {
                        if sender.send(&response).await.is_err() {
                            return Ok(LoopOutcome::Disconnected);
                        }
                    }
                    self.refresh_snapshot("connected", None, None);
                }
                Next::Worker(None) => return Ok(LoopOutcome::Disconnected),
                Next::Tick => {
                    let now = now_ms();
                    self.tick(now, sender).await;
                    self.refresh_snapshot("connected", None, None);
                }
            }
        }
    }

    async fn tick(&mut self, now: i64, sender: &mut WsSender) {
        self.creds.remove_expired(now);
        let mut frames = self.due_remove_frames(now);
        if let Some(active) = self.backend.active().cloned() {
            let _ = self.pool.shrink_idle(
                &active.backend_id,
                active.revision,
                now,
                self.policy.idle_timeout_ms,
            );
        }
        frames.push(self.capacity_frame(now));
        if now.saturating_sub(self.last_lease_request_ms) >= 60_000 {
            self.last_lease_request_ms = now;
            let body = LeaseExpiry {
                expires_at: self.lease_expires_at.unwrap_or(0),
            };
            if let Ok(body) = serde_json::to_value(body) {
                frames.push(Frame::new(
                    FrameKind::LeaseRenew,
                    fresh_mid(),
                    now,
                    None,
                    body,
                ));
            }
        }
        for frame in frames {
            if sender.send(&frame).await.is_err() {
                break;
            }
        }
    }

    async fn drain_workers(&mut self) -> Result<(), String> {
        while self
            .tasks
            .snapshot()
            .iter()
            .any(|t| matches!(t.state.as_str(), "accepted" | "running"))
        {
            let next = {
                tokio::select! {
                    worker = self.worker_rx.recv() => worker,
                    _ = tokio::time::sleep(Duration::from_millis(500)) => None,
                    _ = tokio::signal::ctrl_c() => { break; }
                }
            };
            if let Some(event) = next {
                let _ = self.handle_worker(event).await;
                self.refresh_snapshot("disconnected", Some("draining".into()), None);
            }
        }
        self.refresh_snapshot("disconnected", Some("stopped".into()), None);
        Ok(())
    }

    fn backend_status_frame(&self, now: i64) -> Frame {
        let active = self.backend.active().map(|a| ActiveRevision {
            backend_id: a.backend_id.clone(),
            revision: a.revision,
        });
        let revisions = self
            .backend
            .snapshot_revisions()
            .into_iter()
            .filter_map(|r| serde_json::to_value(r).ok())
            .collect();
        let body = BackendStatus {
            active,
            revisions,
            downloads: Vec::new(),
        };
        Frame::new(
            FrameKind::BackendStatus,
            fresh_mid(),
            now,
            None,
            serde_json::to_value(body).unwrap_or(Value::Null),
        )
    }

    fn capacity_frame(&self, now: i64) -> Frame {
        let body = CapacityUpdate {
            node_id: self.node_id.clone(),
            slots: self.pool.capacity_slots(),
            ts: now,
        };
        Frame::new(
            FrameKind::CapacityUpdate,
            fresh_mid(),
            now,
            None,
            serde_json::to_value(body).unwrap_or(Value::Null),
        )
    }

    fn reject_task(&self, now: i64, task_id: &str, request_id: &str, reason: &str) -> Frame {
        response(
            FrameKind::TaskReject,
            now,
            &json!({"task_id": task_id, "request_id": request_id, "reason": reason}),
        )
    }

    async fn handle_frame(&mut self, frame: Frame, now: i64) -> Result<Vec<Frame>, String> {
        let Some(kind) = frame.frame_kind() else {
            return Ok(Vec::new());
        };
        let hash = body_hash(&kind, &frame.body);
        if self.processed.seen(&frame.mid, &hash) {
            return Ok(self
                .processed
                .response(&frame.mid)
                .map(|mut reply| {
                    reply.resent = Some(true);
                    vec![reply]
                })
                .unwrap_or_default());
        }
        if self.processed.has_mid(&frame.mid) {
            return Err("mid reused with a different body".to_owned());
        }
        let responses = self.dispatch_frame(kind, &frame, now).await?;
        self.processed
            .remember(&frame.mid, &hash, responses.first().cloned(), now)?;
        Ok(responses)
    }

    async fn dispatch_frame(
        &mut self,
        kind: FrameKind,
        frame: &Frame,
        now: i64,
    ) -> Result<Vec<Frame>, String> {
        match kind {
            FrameKind::LeaseRenew => {
                let body: LeaseExpiry = parse_body(&frame.body)?;
                self.lease_expires_at = Some(body.expires_at);
                Ok(vec![response(
                    FrameKind::LeaseRenewAck,
                    now,
                    &json!({"expires_at": body.expires_at}),
                )])
            }
            FrameKind::LeaseRenewAck => {
                let body: LeaseExpiry = parse_body(&frame.body)?;
                self.lease_expires_at = Some(body.expires_at);
                Ok(Vec::new())
            }
            FrameKind::ModelCredential => {
                let body: ModelCredential = parse_body(&frame.body)?;
                if !body.value.is_empty() && body.expires_at > now {
                    self.creds.install(
                        &body.api_key_env,
                        SecretString::new(body.value),
                        body.expires_at,
                    );
                }
                Ok(Vec::new())
            }
            FrameKind::ModelProfile => Ok(Vec::new()),
            FrameKind::BackendOffer => self.handle_offer(&frame.body, now),
            FrameKind::DownloadGrant => {
                let body: DownloadGrant = parse_body(&frame.body)?;
                self.start_downloads(body)?;
                Ok(Vec::new())
            }
            FrameKind::BackendCommit => {
                let body: BackendCommit = parse_body(&frame.body)?;
                match self
                    .backend
                    .commit(&body.backend_id, body.revision, &self.scheduler_pub)
                {
                    Ok(()) => Ok(vec![response(
                        FrameKind::BackendCommitAck,
                        now,
                        &json!({"state": "staged"}),
                    )]),
                    Err(error) => {
                        if error.contains("integrity") || error.contains("signature") {
                            let _ = self
                                .backend
                                .discard_staging(&body.backend_id, body.revision);
                        }
                        Ok(vec![response(
                            FrameKind::BackendCommitAck,
                            now,
                            &json!({"state": "rejected", "reason": error}),
                        )])
                    }
                }
            }
            FrameKind::BackendActivate => {
                verify_control_signature(
                    "backend.activate",
                    &frame.mid,
                    frame.ts,
                    &frame.body,
                    &self.scheduler_pub,
                )
                .map_err(|_| "protocol: unauthorized".to_owned())?;
                let body: BackendActivate = parse_body(&frame.body)?;
                self.handle_activate(body, now).await
            }
            FrameKind::BackendRetire => {
                verify_control_signature(
                    "backend.retire",
                    &frame.mid,
                    frame.ts,
                    &frame.body,
                    &self.scheduler_pub,
                )
                .map_err(|_| "protocol: unauthorized".to_owned())?;
                let body: BackendRetire = parse_body(&frame.body)?;
                let _ = self.backend.retire(&body.backend_id, body.revision)?;
                let slot_ids: Vec<String> = self
                    .pool
                    .slots()
                    .iter()
                    .filter(|s| s.backend_id == body.backend_id && s.revision == body.revision)
                    .map(|s| s.slot_id.clone())
                    .collect();
                Ok(vec![
                    response(
                        FrameKind::BackendRetireAck,
                        now,
                        &json!({
                            "backend_id": body.backend_id, "revision": body.revision, "affected_sandboxes": slot_ids
                        }),
                    ),
                    self.capacity_frame(now),
                ])
            }
            FrameKind::BackendRemovePrepare => self.handle_remove_prepare(&frame.body, now),
            FrameKind::BackendRemoveCommit => self.handle_remove_commit(frame, now),
            FrameKind::BackendRemoveCancel => self.handle_remove_cancel(frame, now),
            FrameKind::TaskAssign => self.handle_task_assign(&frame.body, now).await,
            FrameKind::TaskCancel => {
                verify_control_signature(
                    "task.cancel",
                    &frame.mid,
                    frame.ts,
                    &frame.body,
                    &self.scheduler_pub,
                )
                .map_err(|_| "protocol: unauthorized".to_owned())?;
                let body: TaskCancel = parse_body(&frame.body)?;
                if let Some(sender) = self.cancels.remove(&body.task_id) {
                    self.cancel_requested.insert(body.task_id.clone());
                    let _ = sender.send(());
                }
                Ok(Vec::new())
            }
            FrameKind::TaskAck | FrameKind::TaskReject => {
                let body: TaskAck = parse_body(&frame.body)?;
                if let Some(unacked) = self.find_unacked(&body.task_id, &body.request_id).cloned() {
                    self.outbox.ack(&unacked.mid)?;
                }
                Ok(Vec::new())
            }
            FrameKind::UploadGrant => {
                let body: UploadGrant = parse_body(&frame.body)?;
                self.start_uploads(body);
                Ok(Vec::new())
            }
            _ => Ok(Vec::new()),
        }
    }

    fn handle_offer(&mut self, body: &Value, now: i64) -> Result<Vec<Frame>, String> {
        let offer: BackendOffer = parse_body(body)?;
        let hint = offer.manifest.clone();
        match self
            .backend
            .receive_offer(&offer.manifest, &self.scheduler_pub)
        {
            Ok(manifest) => {
                if let Err(error) = self.backend.apply_inline(&manifest, &offer.inline) {
                    let _ = self
                        .backend
                        .discard_staging(&manifest.backend_id, manifest.revision);
                    return Ok(vec![response(
                        FrameKind::BackendReject,
                        now,
                        &json!({
                            "backend_id": manifest.backend_id, "revision": manifest.revision, "reason": error
                        }),
                    )]);
                }
                let missing: Vec<String> = manifest
                    .artifacts
                    .iter()
                    .filter(|a| a.transport != "inline")
                    .map(|a| format!("{}:{}", a.role, a.name))
                    .collect();
                Ok(vec![response(
                    FrameKind::BackendAccept,
                    now,
                    &json!({
                        "backend_id": manifest.backend_id, "revision": manifest.revision,
                        "missing": missing, "downloaded": []
                    }),
                )])
            }
            Err(error) => {
                let backend_id = hint
                    .get("backend_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let revision = hint.get("revision").and_then(Value::as_u64).unwrap_or(0);
                Ok(vec![response(
                    FrameKind::BackendReject,
                    now,
                    &json!({
                        "backend_id": backend_id, "revision": revision, "reason": error
                    }),
                )])
            }
        }
    }

    fn start_downloads(&mut self, grant: DownloadGrant) -> Result<(), String> {
        if self
            .backend
            .record(&grant.backend_id, grant.revision)
            .is_none()
        {
            return Err("download grant for unknown revision".to_owned());
        }
        let manifest = self
            .backend
            .manifest_staged(grant.revision, &self.scheduler_pub)?;
        if manifest.backend_id != grant.backend_id {
            return Err("download grant backend_id mismatch".to_owned());
        }
        let staging = self.backend.staging_dir(grant.revision);
        let tracker = self
            .downloads
            .entry((grant.backend_id.clone(), grant.revision))
            .or_default();
        if tracker.pending == 0 {
            tracker.downloaded.clear();
        }
        tracker.pending += grant.artifacts.len();
        for item in grant.artifacts {
            let artifact = manifest
                .artifact(&item.role, &item.name)
                .ok_or("grant artifact is not in the signed manifest")?
                .clone();
            if artifact.digest != item.digest
                || artifact.size != item.size
                || artifact.transport != "https"
            {
                return Err("download grant does not match signed artifact".to_owned());
            }
            let relative = manifest
                .artifact_relative_path(&artifact)
                .map_err(|e| e.to_string())?;
            let final_path = crate::storage::safe_join(&staging.join("artifacts"), &relative)?;
            let mut part_os = final_path.as_os_str().to_os_string();
            part_os.push(".part");
            let part = std::path::PathBuf::from(part_os);
            let tx = self.worker_tx.clone();
            let client = self.http.clone();
            let token = SecretString::new(item.token);
            let url = item.url;
            let digest = artifact.digest;
            let size = artifact.size;
            let backend_id = grant.backend_id.clone();
            let revision = grant.revision;
            let role = artifact.role.clone();
            let name = artifact.name.clone();
            tokio::spawn(async move {
                let started = std::time::Instant::now();
                let result = match fetch_artifact(&client, &url, &token, &part, &digest, size).await
                {
                    Ok(outcome) => match tokio::fs::rename(&part, &final_path).await {
                        Ok(()) => Ok(outcome.bytes),
                        Err(error) => Err((
                            DownloadErrorKind::Transient,
                            format!("install artifact: {error}"),
                        )),
                    },
                    Err(error) => Err((error.kind, error.message)),
                };
                let _ = tx.send(WorkerEvent::Download {
                    backend_id,
                    revision,
                    role,
                    name,
                    elapsed_ms: started.elapsed().as_millis() as u64,
                    result,
                });
            });
        }
        Ok(())
    }

    async fn handle_activate(
        &mut self,
        body: BackendActivate,
        now: i64,
    ) -> Result<Vec<Frame>, String> {
        let runner = match self
            .backend
            .staged_runner(body.revision, &self.scheduler_pub)
        {
            Ok(runner) => runner,
            Err(error) => {
                return Ok(vec![response(
                    FrameKind::BackendActivateAck,
                    now,
                    &json!({"revision": body.revision, "health": error, "state": "rejected"}),
                )]);
            }
        };
        let health = match crate::driver::probe_runner(&runner).await {
            Ok(version) => version,
            Err(error) => {
                return Ok(vec![response(
                    FrameKind::BackendActivateAck,
                    now,
                    &json!({"revision": body.revision, "health": error, "state": "rejected"}),
                )]);
            }
        };
        match self.backend.activate(
            &body.backend_id,
            body.revision,
            &self.scheduler_pub,
            now,
            false,
        ) {
            Ok(_) => {
                let _ = self.pool.drain_except(&body.backend_id, body.revision);
                let _ = self
                    .pool
                    .ensure_baseline(&body.backend_id, body.revision, now);
                Ok(vec![
                    response(
                        FrameKind::BackendActivateAck,
                        now,
                        &json!({"revision": body.revision, "health": health, "state": "active"}),
                    ),
                    self.capacity_frame(now),
                ])
            }
            Err(error) => Ok(vec![
                response(
                    FrameKind::BackendActivateAck,
                    now,
                    &json!({"revision": body.revision, "health": health, "state": "rejected"}),
                ),
                response(
                    FrameKind::BackendReject,
                    now,
                    &json!({"backend_id": body.backend_id, "revision": body.revision, "reason": error}),
                ),
            ]),
        }
    }

    fn handle_remove_prepare(&mut self, body: &Value, now: i64) -> Result<Vec<Frame>, String> {
        let prepare: BackendRemovePrepare = parse_body(body)?;
        let active = self
            .backend
            .active()
            .is_some_and(|a| a.backend_id == prepare.backend_id && a.revision == prepare.revision);
        let busy = self.pool.busy_count(&prepare.backend_id, prepare.revision) as u64;
        let live = self.pool.live_count(&prepare.backend_id, prepare.revision) as u64;
        let affected: Vec<String> = self
            .pool
            .slots()
            .iter()
            .filter(|s| s.backend_id == prepare.backend_id && s.revision == prepare.revision)
            .map(|s| s.slot_id.clone())
            .collect();
        let bytes_estimate =
            self.backend
                .staging_bytes(prepare.revision)
                .saturating_add(directory_bytes(
                    &self.backend.revision_dir(prepare.revision),
                ));
        let mut nonce_bytes = [0u8; 16];
        getrandom::fill(&mut nonce_bytes).map_err(|e| e.to_string())?;
        let plan_id = fresh_mid();
        let nonce = hex::encode(nonce_bytes);
        let expires_at = now.saturating_add(PLAN_TTL_MS);
        let plan = RemovePlan {
            plan_id: plan_id.clone(),
            nonce: nonce.clone(),
            backend_id: prepare.backend_id.clone(),
            revision: prepare.revision,
            active,
            busy,
            idle: live.saturating_sub(busy),
            bytes_estimate,
            affected_sandboxes: affected.clone(),
            expires_at,
            state: "planned".to_owned(),
            created_at_ms: now,
            execute_at_ms: None,
            bytes_freed: None,
        };
        let frame = response(
            FrameKind::BackendRemovePlan,
            now,
            &json!({
                "plan_id": plan_id, "nonce": nonce, "backend_id": prepare.backend_id,
                "revision": prepare.revision, "active": active, "busy": busy,
                "idle": live.saturating_sub(busy), "bytes_estimate": bytes_estimate,
                "affected_sandboxes": affected, "expires_at": expires_at
            }),
        );
        self.removes.insert(plan)?;
        Ok(vec![frame])
    }

    fn handle_remove_commit(&mut self, frame: &Frame, now: i64) -> Result<Vec<Frame>, String> {
        verify_control_signature(
            "backend.remove.commit",
            &frame.mid,
            frame.ts,
            &frame.body,
            &self.scheduler_pub,
        )
        .map_err(|_| "protocol: unauthorized".to_owned())?;
        let body: BackendRemoveCommit = parse_body(&frame.body)?;
        let Some(plan) = self.removes.get(&body.plan_id).cloned() else {
            return Ok(vec![response(
                FrameKind::BackendRemoveAck,
                now,
                &json!({"plan_id": body.plan_id, "backend_id": "", "revision": 0, "state": "rejected", "reason": "plan_expired"}),
            )]);
        };
        let rejected = |reason: &str, plan: &RemovePlan| {
            response(
                FrameKind::BackendRemoveAck,
                now,
                &json!({
                    "plan_id": plan.plan_id, "backend_id": plan.backend_id, "revision": plan.revision,
                    "state": "rejected", "reason": reason
                }),
            )
        };
        if !matches!(plan.state.as_str(), "scheduled" | "planned") || now > plan.expires_at {
            return Ok(vec![rejected("plan_expired", &plan)]);
        }
        if remove_confirm(&plan.plan_id, &plan.nonce, &plan.backend_id, plan.revision)
            != body.confirm
            || body.nonce != plan.nonce
        {
            return Ok(vec![rejected("bad_remove_confirm", &plan)]);
        }
        if body.execute_at < now.saturating_add(REMOVE_GRACE_MS - 300_000) {
            return Ok(vec![rejected("plan_expired", &plan)]);
        }
        if plan.state == "planned" {
            self.removes.schedule(&plan.plan_id, body.execute_at)?;
        }
        Ok(vec![response(
            FrameKind::BackendRemoveAck,
            now,
            &json!({
                "plan_id": plan.plan_id, "backend_id": plan.backend_id, "revision": plan.revision, "state": "scheduled"
            }),
        )])
    }

    fn handle_remove_cancel(&mut self, frame: &Frame, now: i64) -> Result<Vec<Frame>, String> {
        verify_control_signature(
            "backend.remove.cancel",
            &frame.mid,
            frame.ts,
            &frame.body,
            &self.scheduler_pub,
        )
        .map_err(|_| "protocol: unauthorized".to_owned())?;
        let body: BackendRemoveCancel = parse_body(&frame.body)?;
        let Some(plan) = self.removes.get(&body.plan_id).cloned() else {
            return Ok(Vec::new());
        };
        match self.removes.cancel(&body.plan_id, now) {
            Ok(()) => Ok(vec![response(
                FrameKind::BackendRemoveAck,
                now,
                &json!({
                    "plan_id": plan.plan_id, "backend_id": plan.backend_id, "revision": plan.revision, "state": "cancelled"
                }),
            )]),
            Err(error) => Ok(vec![response(
                FrameKind::BackendRemoveAck,
                now,
                &json!({
                    "plan_id": plan.plan_id, "backend_id": plan.backend_id, "revision": plan.revision,
                    "state": "rejected", "reason": error
                }),
            )]),
        }
    }

    fn due_remove_frames(&mut self, now: i64) -> Vec<Frame> {
        let mut frames = Vec::new();
        for plan in self.removes.due(now) {
            let active = self
                .backend
                .active()
                .is_some_and(|a| a.backend_id == plan.backend_id && a.revision == plan.revision);
            if active || self.pool.busy_count(&plan.backend_id, plan.revision) > 0 {
                eprintln!("remove plan {} blocked by backend_in_use", plan.plan_id);
                continue;
            }
            if self.removes.mark_executing(&plan.plan_id).is_err() {
                continue;
            }
            let result = match self.pool.remove_revision(&plan.backend_id, plan.revision) {
                Ok(_) => self
                    .backend
                    .remove_revision(&plan.backend_id, plan.revision),
                Err(error) => Err(error),
            };
            match result {
                Ok(bytes) => {
                    let _ = self.removes.mark_done(&plan.plan_id, bytes);
                    let remaining: Vec<u64> = self
                        .backend
                        .snapshot_revisions()
                        .into_iter()
                        .filter(|r| r.backend_id == plan.backend_id)
                        .map(|r| r.revision)
                        .collect();
                    frames.push(response(
                        FrameKind::BackendRemoveAck,
                        now,
                        &json!({
                            "plan_id": plan.plan_id, "backend_id": plan.backend_id,
                            "revision": plan.revision, "state": "done",
                            "bytes_freed": bytes, "remaining_revisions": remaining
                        }),
                    ));
                    frames.push(self.capacity_frame(now));
                }
                Err(error) => eprintln!("remove plan {} failed: {error}", plan.plan_id),
            }
        }
        frames
    }

    async fn handle_task_assign(&mut self, body: &Value, now: i64) -> Result<Vec<Frame>, String> {
        let text = |key: &str| {
            body.get(key)
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned()
        };
        let task_id = text("task_id");
        let request_id = text("request_id");
        if verify_task_assign_signature(body, &self.task_pub).is_err() {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "bad_assign_signature",
            )]);
        }
        let assign: TaskAssign = parse_body(body)?;
        let task_id = assign.task_id.clone();
        let request_id = assign.request_id.clone();
        if assign.conn_id != self.conn_id {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "unauthorized",
            )]);
        }
        if self.draining {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "no_capacity",
            )]);
        }
        if self.lease_expires_at.is_none_or(|until| until <= now) {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "lease_expired",
            )]);
        }
        let Some(record) = self
            .backend
            .record(&assign.backend_id, assign.revision)
            .cloned()
        else {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "revision_mismatch",
            )]);
        };
        if self
            .backend
            .is_tombstoned(&assign.backend_id, assign.revision)
        {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "revision_mismatch",
            )]);
        }
        if record.retired {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "revision_retired",
            )]);
        }
        if !matches!(record.state.as_str(), "active" | "installed") {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "backend_not_active",
            )]);
        }
        if let Some(existing) = self.tasks.by_request(&request_id).cloned() {
            if matches!(existing.state.as_str(), "accepted" | "running") {
                if existing.task_id == task_id {
                    return Ok(vec![response(
                        FrameKind::TaskAccepted,
                        now,
                        &json!({
                            "task_id": task_id, "request_id": request_id,
                            "sandbox": existing.slot_id.unwrap_or_default()
                        }),
                    )]);
                }
                return Ok(vec![self.reject_task(
                    now,
                    &task_id,
                    &request_id,
                    "duplicate_task",
                )]);
            }
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "request_id_fenced",
            )]);
        }
        if self.fences.is_fenced(&request_id, now) {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "request_id_fenced",
            )]);
        }
        let envelope_id = serde_json::from_str::<Value>(&assign.envelope)
            .ok()
            .and_then(|v| v.get("id").and_then(Value::as_str).map(str::to_owned));
        if envelope_id.as_deref() != Some(task_id.as_str()) {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "task_id_mismatch",
            )]);
        }
        let manifest = match self
            .backend
            .installed_manifest(assign.revision, &self.scheduler_pub)
        {
            Ok(m) => m,
            Err(_) => {
                return Ok(vec![self.reject_task(
                    now,
                    &task_id,
                    &request_id,
                    "backend_not_active",
                )]);
            }
        };
        let artifact_root = self.backend.revision_dir(assign.revision).join("artifacts");
        let paths = match artifact_paths(&manifest, &artifact_root) {
            Ok(p) => p,
            Err(_) => {
                return Ok(vec![self.reject_task(
                    now,
                    &task_id,
                    &request_id,
                    "revision_mismatch",
                )]);
            }
        };
        let find = |role: &str| {
            manifest
                .artifacts
                .iter()
                .find(|a| a.role == role)
                .and_then(|a| paths.get(&(a.role.clone(), a.name.clone())).cloned())
        };
        let (Some(runner), Some(image), Some(workload)) =
            (find("rungvx"), find("image"), find("workload"))
        else {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "revision_mismatch",
            )]);
        };
        let Some(slot_id) =
            self.pool
                .reserve(&assign.backend_id, assign.revision, &task_id, now)?
        else {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "no_capacity",
            )]);
        };
        let session_dir = self
            .paths
            .sessions_dir()
            .join(safe_component(&task_id))
            .join(safe_component(&request_id));
        self.tasks.put(TaskRecord {
            task_id: task_id.clone(),
            request_id: request_id.clone(),
            backend_id: assign.backend_id.clone(),
            revision: assign.revision,
            state: "accepted".to_owned(),
            slot_id: Some(slot_id.clone()),
            accepted_at_ms: now,
            started_at_ms: None,
            finished_at_ms: None,
            session_dir: Some(session_dir.display().to_string()),
            detail: None,
        })?;
        let accepted = response(
            FrameKind::TaskAccepted,
            now,
            &json!({"task_id": task_id, "request_id": request_id, "sandbox": slot_id}),
        );
        let Some(credential) = self.creds.valid(&manifest.model.api_key_env, now) else {
            let mut frames = vec![accepted];
            frames.push(self.finish_local_failure(
                &task_id,
                &request_id,
                &slot_id,
                &session_dir,
                "credential unavailable or expired",
                now,
            )?);
            frames.push(self.capacity_frame(now));
            return Ok(frames);
        };
        let config = TaskDriverConfig {
            rungvx: runner,
            image,
            binary: workload,
            effective_template: self.backend.revision_dir(assign.revision).join("effective"),
            api_key_env: manifest.model.api_key_env.clone(),
            host_ca_certs: true,
        };
        let spec = TaskSpec {
            session_dir: session_dir.clone(),
            envelope_line: assign.envelope.clone(),
            gateway_key: assign.gateway_key.clone(),
            credential: Some(credential),
            deadline: Duration::from_millis(assign.deadline_ms.max(1) as u64),
        };
        let (cancel_tx, cancel_rx) = oneshot::channel();
        self.cancels.insert(task_id.clone(), cancel_tx);
        let tx = self.worker_tx.clone();
        let started_task = task_id.clone();
        let started_tx = tx.clone();
        let on_started: Box<dyn FnOnce() + Send> = Box::new(move || {
            let _ = started_tx.send(WorkerEvent::TaskStarted {
                task_id: started_task,
            });
        });
        let (done_task, done_request, done_slot, done_session) = (
            task_id.clone(),
            request_id.clone(),
            slot_id.clone(),
            session_dir.display().to_string(),
        );
        let executor = self.executor.clone();
        tokio::spawn(async move {
            let result = executor
                .run(config, spec, cancel_rx, Some(on_started))
                .await;
            let _ = tx.send(WorkerEvent::TaskDone {
                task_id: done_task,
                request_id: done_request,
                slot_id: done_slot,
                session_dir: done_session,
                result,
            });
        });
        Ok(vec![accepted])
    }

    fn finish_local_failure(
        &mut self,
        task_id: &str,
        request_id: &str,
        slot_id: &str,
        session_dir: &Path,
        detail: &str,
        now: i64,
    ) -> Result<Frame, String> {
        let _ = self.pool.release(slot_id, now);
        self.tasks
            .set_state(task_id, "finished", now, Some(detail.to_owned()))?;
        self.fences.fence(request_id, now)?;
        let artifacts = collect_artifacts(session_dir).unwrap_or_default();
        let body = TaskFinished {
            task_id: task_id.to_owned(),
            request_id: request_id.to_owned(),
            envelope_id: task_id.to_owned(),
            terminal_line: None,
            exit_code: -1,
            result_head: String::new(),
            meta: None,
            session_digest: session_digest(&artifacts),
            elapsed_ms: 0,
            artifacts,
        };
        let frame = Frame::new(
            FrameKind::TaskFinished,
            fresh_mid(),
            now,
            None,
            serde_json::to_value(body).map_err(|e| e.to_string())?,
        );
        self.outbox.put(frame.clone())?;
        Ok(frame)
    }

    fn find_unacked(&self, task_id: &str, request_id: &str) -> Option<&Frame> {
        self.outbox.pending().into_iter().find(|frame| {
            frame.frame_kind() == Some(FrameKind::TaskFinished)
                && frame.body.get("task_id").and_then(Value::as_str) == Some(task_id)
                && frame.body.get("request_id").and_then(Value::as_str) == Some(request_id)
        })
    }

    fn start_uploads(&mut self, grant: UploadGrant) {
        let Some(record) = self.tasks.get(&grant.task_id).cloned() else {
            return;
        };
        let Some(session_dir) = record.session_dir.clone() else {
            return;
        };
        let Some(finished) = self
            .find_unacked(&grant.task_id, &grant.request_id)
            .cloned()
        else {
            return;
        };
        let artifacts = finished
            .body
            .get("artifacts")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for item in grant.artifacts {
            let matched = artifacts.iter().find(|a| {
                a.get("role").and_then(Value::as_str) == Some(item.role.as_str())
                    && a.get("digest").and_then(Value::as_str) == Some(item.digest.as_str())
            });
            if matched.is_none() {
                continue;
            }
            let Some(path) = artifact_session_path(Path::new(&session_dir), &item.role) else {
                continue;
            };
            let client = self.http.clone();
            let tx = self.worker_tx.clone();
            let token = SecretString::new(item.token);
            let (url, task_id, role, digest) = (
                item.url,
                grant.task_id.clone(),
                item.role.clone(),
                item.digest.clone(),
            );
            tokio::spawn(async move {
                let ok = upload_one(&client, &url, &token, &path, &digest).await;
                let _ = tx.send(WorkerEvent::Upload {
                    task_id,
                    role,
                    digest,
                    ok,
                });
            });
        }
    }

    async fn handle_worker(&mut self, event: WorkerEvent) -> Vec<Frame> {
        let now = now_ms();
        match event {
            WorkerEvent::Download {
                backend_id,
                revision,
                role,
                name,
                elapsed_ms,
                result,
            } => {
                let key = (backend_id.clone(), revision);
                match result {
                    Ok(bytes) => {
                        let mut completed: Option<Vec<DownloadedArtifact>> = None;
                        if let Some(tracker) = self.downloads.get_mut(&key) {
                            tracker.pending = tracker.pending.saturating_sub(1);
                            tracker.downloaded.push(DownloadedArtifact {
                                role,
                                name,
                                bytes,
                                ms: elapsed_ms,
                            });
                            if tracker.pending == 0 {
                                completed = Some(tracker.downloaded.clone());
                            }
                        }
                        if let Some(downloaded) = completed {
                            self.downloads.remove(&key);
                            return vec![response(
                                FrameKind::BackendAccept,
                                now,
                                &json!({
                                    "backend_id": backend_id,
                                    "revision": revision,
                                    "missing": [],
                                    "downloaded": downloaded
                                }),
                            )];
                        }
                        Vec::new()
                    }
                    Err((kind, message)) => {
                        eprintln!("download {role}:{name} failed: {message}");
                        self.downloads.remove(&key);
                        if kind == DownloadErrorKind::Integrity {
                            let _ = self.backend.discard_staging(&backend_id, revision);
                            return vec![response(
                                FrameKind::BackendReject,
                                now,
                                &json!({
                                    "backend_id": backend_id, "revision": revision, "reason": message
                                }),
                            )];
                        }
                        Vec::new()
                    }
                }
            }
            WorkerEvent::TaskStarted { task_id } => {
                let _ = self.tasks.set_state(&task_id, "running", now, None);
                if let Some(record) = self.tasks.get(&task_id) {
                    return vec![response(
                        FrameKind::TaskStarted,
                        now,
                        &json!({
                            "task_id": record.task_id, "request_id": record.request_id, "ts": now
                        }),
                    )];
                }
                Vec::new()
            }
            WorkerEvent::TaskDone {
                task_id,
                request_id,
                slot_id,
                session_dir,
                result,
            } => {
                let _ = self.cancels.remove(&task_id);
                let _ = self.pool.release(&slot_id, now);
                let cancelled = self.cancel_requested.remove(&task_id);
                let dir = Path::new(&session_dir);
                let artifacts = collect_artifacts(dir).unwrap_or_default();
                if cancelled {
                    let _ = self.tasks.set_state(&task_id, "cancelled", now, None);
                    let _ = self.fences.fence(&request_id, now);
                    return vec![
                        response(
                            FrameKind::TaskCancelled,
                            now,
                            &json!({
                                "task_id": task_id, "request_id": request_id, "partial_artifacts": artifacts
                            }),
                        ),
                        self.capacity_frame(now),
                    ];
                }
                let mut secret_values: Vec<SecretString> = self.creds.all_values();
                if let Ok(key) = read_api_key(&self.paths) {
                    secret_values.push(key);
                }
                let secret_refs: Vec<&SecretString> = secret_values.iter().collect();
                let leaked = contains_credential(dir, &artifacts, &secret_refs).unwrap_or(true);
                let (terminal_line, exit_code, result_head, meta, elapsed_ms) = match result {
                    Ok(capture) => (
                        if capture.timed_out {
                            None
                        } else {
                            capture.terminal_line
                        },
                        if capture.timed_out {
                            -1
                        } else {
                            capture.exit_code
                        },
                        capture.result_head,
                        capture.meta,
                        capture.elapsed_ms,
                    ),
                    Err(error) => {
                        eprintln!("task {task_id} failed to run: {error}");
                        (None, -1, String::new(), None, 0)
                    }
                };
                let redact = |text: String| self.creds.redact(&text, secret_refs.last().copied());
                let terminal_line = terminal_line.map(&redact);
                let result_head = redact(result_head);
                let meta = meta.map(|value| redact_json(&redact, value));
                let body = TaskFinished {
                    task_id: task_id.clone(),
                    request_id: request_id.clone(),
                    envelope_id: task_id.clone(),
                    terminal_line,
                    exit_code,
                    result_head,
                    meta,
                    session_digest: session_digest(&artifacts),
                    elapsed_ms,
                    artifacts: if leaked { Vec::new() } else { artifacts },
                };
                let frame = Frame::new(
                    FrameKind::TaskFinished,
                    fresh_mid(),
                    now,
                    None,
                    serde_json::to_value(body).unwrap_or(Value::Null),
                );
                if let Err(error) = self.outbox.put(frame.clone()) {
                    eprintln!("outbox write failed: {error}");
                }
                let _ = self.tasks.set_state(
                    &task_id,
                    "finished",
                    now,
                    Some(if leaked {
                        "credential_leak: uploads disabled".to_owned()
                    } else {
                        String::new()
                    }),
                );
                let _ = self.fences.fence(&request_id, now);
                vec![frame, self.capacity_frame(now)]
            }
            WorkerEvent::Upload {
                task_id,
                role,
                digest,
                ok,
            } => vec![response(
                FrameKind::ArtifactUploaded,
                now,
                &json!({
                    "task_id": task_id, "role": role, "digest": digest, "status": if ok { "ok" } else { "failed" }
                }),
            )],
        }
    }
}

fn redact_json(redact: &impl Fn(String) -> String, value: Value) -> Value {
    let Ok(text) = serde_json::to_string(&value) else {
        return value;
    };
    serde_json::from_str(&redact(text)).unwrap_or(Value::Null)
}

fn parse_body<T: serde::de::DeserializeOwned>(body: &Value) -> Result<T, String> {
    serde_json::from_value(body.clone()).map_err(|_| "protocol: invalid body".to_owned())
}

fn response(kind: FrameKind, now: i64, body: &Value) -> Frame {
    Frame::new(kind, fresh_mid(), now, None, body.clone())
}

fn backoff_delay(attempt: u32) -> Duration {
    let base_ms = 1000u64.saturating_mul(1u64 << attempt.min(5));
    let cap_ms = base_ms.min(30_000);
    let mut random = [0u8; 8];
    let _ = getrandom::fill(&mut random);
    let jitter = u64::from_le_bytes(random) % cap_ms.max(2);
    Duration::from_millis(jitter)
}

async fn upload_one(
    client: &reqwest::Client,
    url: &str,
    token: &SecretString,
    path: &Path,
    expected_digest: &str,
) -> bool {
    match url::Url::parse(url) {
        Ok(parsed) if parsed.scheme() == "https" && parsed.host_str().is_some() => {}
        _ => return false,
    }
    let bytes = match tokio::fs::read(path).await {
        Ok(bytes) => bytes,
        Err(_) => return false,
    };
    let digest = format!("sha256:{}", hex::encode(sha2::Sha256::digest(&bytes)));
    if digest != expected_digest {
        return false;
    }
    let mut request = client.put(url).body(bytes);
    if !token.is_empty() {
        request = request.header("authorization", format!("Bearer {}", token.expose()));
    }
    matches!(request.send().await, Ok(response) if response.status().is_success())
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;
    use fh_protocol::manifest::{Artifact, Manifest, ModelConfig};
    use fh_protocol::sign::{
        control_signing_domain, sign_bytes, signing_public_key_hex, task_assign_domain,
    };
    use sha2::{Digest, Sha256};

    fn inline_manifest(seed: &str) -> Value {
        let bytes = [
            ("rungvx", "rungvx.bin", b"runner".as_slice()),
            ("image", "image.tar", b"image".as_slice()),
            ("workload", "freehand-mbt.bin", b"workload".as_slice()),
        ];
        let artifacts: Vec<Artifact> = bytes
            .iter()
            .map(|(role, name, data)| Artifact {
                role: (*role).into(),
                name: (*name).into(),
                digest: format!("sha256:{}", hex::encode(Sha256::digest(data))),
                size: data.len() as u64,
                transport: "inline".into(),
                meta: None,
            })
            .collect();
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
                api_base: "https://model.example".into(),
                model: "m".into(),
                provider: "p".into(),
                params: json!({}),
                api_key_env: "MODEL_KEY".into(),
            },
            sig: String::new(),
        };
        let unsigned = manifest.signed_unsigned_json().unwrap();
        manifest.sig = sign_bytes(seed, unsigned.as_bytes()).unwrap();
        serde_json::to_value(manifest).unwrap()
    }

    fn inline_value() -> Value {
        let encode = |data: &[u8]| base64::engine::general_purpose::STANDARD.encode(data);
        json!([
            {"role": "rungvx", "name": "rungvx.bin", "data": encode(b"runner")},
            {"role": "image", "name": "image.tar", "data": encode(b"image")},
            {"role": "workload", "name": "freehand-mbt.bin", "data": encode(b"workload")}
        ])
    }

    async fn fixture() -> (tempfile::TempDir, Supervisor, String, String) {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let sched_seed = hex::encode([5u8; 32]);
        let task_seed = hex::encode([6u8; 32]);
        let sched_pub = signing_public_key_hex(&sched_seed).unwrap();
        let task_pub = signing_public_key_hex(&task_seed).unwrap();
        let manifest_value = inline_manifest(&sched_seed);
        let manifest: Manifest = serde_json::from_value(manifest_value.clone()).unwrap();
        {
            let mut store = BackendStore::open(&paths).unwrap();
            store.receive_offer(&manifest_value, &sched_pub).unwrap();
            store.apply_inline(&manifest, &inline_value()).unwrap();
            store.commit("gvx-test", 1, &sched_pub).unwrap();
            store
                .activate("gvx-test", 1, &sched_pub, 10, false)
                .unwrap();
        }
        let mut sup = Supervisor::open(paths).await.unwrap();
        sup.conn_id = "conn-1".into();
        sup.scheduler_pub = sched_pub;
        sup.task_pub = task_pub;
        sup.lease_expires_at = Some(now_ms() + 100_000);
        (dir, sup, sched_seed, task_seed)
    }

    fn assign_frame(
        task_seed: &str,
        task_id: &str,
        request_id: &str,
        conn_id: &str,
        envelope: &str,
    ) -> Frame {
        let ts = now_ms();
        let domain = task_assign_domain(
            task_id, "gvx-test", 1, conn_id, envelope, "gw-key", ts, 30_000, request_id,
        );
        let sig = sign_bytes(task_seed, domain.as_bytes()).unwrap();
        let body = json!({
            "task_id": task_id, "request_id": request_id, "backend_id": "gvx-test",
            "revision": 1, "conn_id": conn_id, "envelope": envelope, "gateway_key": "gw-key",
            "deadline_ms": 30_000, "ts": ts, "sig": sig
        });
        Frame::new(FrameKind::TaskAssign, fresh_mid(), ts, None, body)
    }

    #[tokio::test]
    async fn assign_validation_rejects_before_slot_or_fence_mutation() {
        let (_dir, mut sup, _sched, task_seed) = fixture().await;
        let envelope = r#"{"v":1,"id":"t_1","kind":"task"}"#;

        let mut bad = assign_frame(&task_seed, "t_1", "req-bad-sig", "conn-1", envelope);
        bad.body["deadline_ms"] = json!(99_999);
        let out = sup.handle_frame(bad, now_ms()).await.unwrap();
        assert_eq!(out[0].body["reason"], "bad_assign_signature");

        let wrong_conn = assign_frame(&task_seed, "t_1", "req-conn", "other-conn", envelope);
        let out = sup.handle_frame(wrong_conn, now_ms()).await.unwrap();
        assert_eq!(out[0].body["reason"], "unauthorized");

        let mismatched = assign_frame(&task_seed, "t_1", "req-id", "conn-1", r#"{"id":"t_other"}"#);
        let out = sup.handle_frame(mismatched, now_ms()).await.unwrap();
        assert_eq!(out[0].body["reason"], "task_id_mismatch");
        assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().busy, 0);

        sup.lease_expires_at = None;
        let expired = assign_frame(&task_seed, "t_1", "req-lease", "conn-1", envelope);
        let out = sup.handle_frame(expired, now_ms()).await.unwrap();
        assert_eq!(out[0].body["reason"], "lease_expired");
        assert!(sup.tasks.get("t_1").is_none());
    }

    #[tokio::test]
    async fn assign_without_credential_finishes_without_spawn_and_is_deduplicated() {
        let (_dir, mut sup, _sched, task_seed) = fixture().await;
        let envelope = r#"{"v":1,"id":"t_1","kind":"task"}"#;
        let frame = assign_frame(&task_seed, "t_1", "req-1", "conn-1", envelope);
        let mid = frame.mid.clone();
        let body = frame.body.clone();
        let ts = frame.ts;
        let now = now_ms();
        let out = sup.handle_frame(frame, now).await.unwrap();
        assert_eq!(out[0].frame_kind(), Some(FrameKind::TaskAccepted));
        assert_eq!(out[1].frame_kind(), Some(FrameKind::TaskFinished));
        assert_eq!(out[1].body["terminal_line"], Value::Null);
        assert_eq!(out[1].body["exit_code"], -1);
        assert_eq!(sup.tasks.get("t_1").unwrap().state, "finished");
        assert_eq!(sup.outbox.len(), 1);
        assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().free, 1);
        assert!(sup.fences.is_fenced("req-1", now));

        let duplicate = Frame::new(FrameKind::TaskAssign, mid, ts, None, body);
        let out = sup.handle_frame(duplicate, now).await.unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].resent, Some(true));
        assert_eq!(sup.outbox.len(), 1);

        let fenced = assign_frame(&task_seed, "t_1", "req-1", "conn-1", envelope);
        let out = sup.handle_frame(fenced, now).await.unwrap();
        assert_eq!(out[0].body["reason"], "request_id_fenced");
    }

    fn signed_control(seed: &str, kind: &str, fields: Value) -> Frame {
        let mid = fresh_mid();
        let ts = now_ms();
        let domain = control_signing_domain(kind, &mid, ts, &fields).unwrap();
        let sig = sign_bytes(seed, domain.as_bytes()).unwrap();
        let mut body = fields;
        body["sig"] = json!(sig);
        let frame_kind = FrameKind::from_str(kind).unwrap();
        Frame::new(frame_kind, mid, ts, None, body)
    }

    #[tokio::test]
    async fn remove_requires_valid_confirm_and_honours_cancel() {
        let (_dir, mut sup, sched_seed, _task_seed) = fixture().await;
        let now = now_ms();
        let prepare = response(
            FrameKind::BackendRemovePrepare,
            now,
            &json!({
                "backend_id": "gvx-test", "revision": 1, "reason": "test"
            }),
        );
        let out = sup.handle_frame(prepare, now).await.unwrap();
        let plan = out[0].body.clone();
        let (plan_id, nonce) = (
            plan["plan_id"].as_str().unwrap().to_owned(),
            plan["nonce"].as_str().unwrap().to_owned(),
        );
        let confirm = remove_confirm(&plan_id, &nonce, "gvx-test", 1);
        let execute_at = now + REMOVE_GRACE_MS;

        let unsigned = json!({
            "plan_id": plan_id, "nonce": nonce, "confirm": "0000000000000000", "execute_at": execute_at
        });
        let bad_confirm = signed_control(&sched_seed, "backend.remove.commit", unsigned);
        let out = sup.handle_frame(bad_confirm, now).await.unwrap();
        assert_eq!(out[0].body["reason"], "bad_remove_confirm");

        let unsigned = json!({
            "plan_id": plan_id, "nonce": nonce, "confirm": confirm, "execute_at": execute_at
        });
        let commit = signed_control(&sched_seed, "backend.remove.commit", unsigned);
        let out = sup.handle_frame(commit, now).await.unwrap();
        assert_eq!(out[0].body["state"], "scheduled");
        assert_eq!(sup.removes.get(&plan_id).unwrap().state, "scheduled");

        let cancel = signed_control(
            &sched_seed,
            "backend.remove.cancel",
            json!({"plan_id": plan_id}),
        );
        let out = sup.handle_frame(cancel, now + 10).await.unwrap();
        assert_eq!(out[0].body["state"], "cancelled");
        assert!(sup.due_remove_frames(execute_at + 1).is_empty());
        assert_eq!(sup.backend.active().unwrap().revision, 1);
    }

    #[tokio::test]
    async fn inbound_mid_dedup_is_scoped_to_websocket_session() {
        let (_dir, mut sup, _sched, _task_seed) = fixture().await;
        sup.processed.set_session("session-1").unwrap();
        let now = now_ms();
        let first = Frame::new(
            FrameKind::LeaseRenew,
            "m_n_1".into(),
            now,
            None,
            json!({"expires_at": now + 60_000}),
        );
        let out = sup.handle_frame(first.clone(), now).await.unwrap();
        assert_eq!(out[0].frame_kind(), Some(FrameKind::LeaseRenewAck));
        assert_eq!(out[0].body["expires_at"], now + 60_000);

        let replay = sup.handle_frame(first, now).await.unwrap();
        assert_eq!(replay[0].resent, Some(true));
        assert_eq!(replay[0].body, out[0].body);

        let conflict = Frame::new(
            FrameKind::LeaseRenew,
            "m_n_1".into(),
            now,
            None,
            json!({"expires_at": now + 90_000}),
        );
        let error = sup.handle_frame(conflict, now).await.unwrap_err();
        assert_eq!(error, "mid reused with a different body");

        sup.processed.set_session("session-2").unwrap();
        let reused = Frame::new(
            FrameKind::LeaseRenew,
            "m_n_1".into(),
            now,
            None,
            json!({"expires_at": now + 90_000}),
        );
        let out = sup.handle_frame(reused, now).await.unwrap();
        assert_eq!(out[0].frame_kind(), Some(FrameKind::LeaseRenewAck));
        assert_eq!(out[0].body["expires_at"], now + 90_000);
    }
}
