use crate::backend::{BackendStore, artifact_paths};
use crate::credentials::CredentialStore;
use crate::driver::{
    RunCapture, TASK_MAX_TURNS_DEFAULT, TASK_MAX_TURNS_LIMIT, TaskDriverConfig, TaskModelOverride,
    TaskSpec,
};
use crate::load::{LoadReading, LoadSampler};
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
use crate::update::{self, UpdateExit, UpdateStore, UpdateWorkerError};
use crate::workspace::{
    PreparedWorkspace, WorkspaceSpec, cleanup_orphan_repos, cleanup_workspace, finalize_workspace,
    prepare_workspace,
};
use crate::wss::{self, Received, WsReceiver, WsSender};
use fh_protocol::frame::{Frame, FrameKind, fresh_mid, validate_freshness};
use fh_protocol::messages::UpdateOffer;
use fh_protocol::messages::*;
use fh_protocol::secret::SecretString;
use fh_protocol::sign::{remove_confirm, verify_control_signature, verify_task_assign_signature};
use serde_json::{Value, json};
use sha2::Digest;
use std::collections::{BTreeMap, HashMap, HashSet};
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

const LOAD_REPORT_INTERVAL_MS: i64 = 5_000;
const SCALE_MEM_HIGH_PERCENT: u64 = 80;
const SCALE_MEM_LOW_PERCENT: u64 = 50;
const SCALE_CPU_LOW_PERCENT: u64 = 75;

/// Hysteresis identical to the scheduler: freeze at >= 80%, stay frozen
/// until memory drops below 50%.
fn next_memory_frozen(old_frozen: bool, memory_percent: u64) -> bool {
    if old_frozen {
        memory_percent >= SCALE_MEM_LOW_PERCENT
    } else {
        memory_percent >= SCALE_MEM_HIGH_PERCENT
    }
}

fn valid_scale_command_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn safe_component(value: &str) -> String {
    hex::encode(&fh_protocol::sign::sha256_hex(value.as_bytes()).as_bytes()[..16])
}

#[derive(Clone, Debug, serde::Serialize)]
struct ModelAttemptSummary {
    model_id: i64,
    model: String,
    provider: String,
    exit_code: i32,
    elapsed_ms: u64,
    timed_out: bool,
    cancelled: bool,
    status: String,
}

enum PreparedAttempt {
    Skipped(TaskModelCandidate),
    Run {
        candidate: TaskModelCandidate,
        credential: SecretString,
        model_override: Option<TaskModelOverride>,
    },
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
    Progress {
        task_id: String,
        request_id: String,
        attempt: u32,
        snapshot: Value,
        captured_at: i64,
    },
    WorkspaceReady {
        task_id: String,
        request_id: String,
        workspace_id: String,
        base_commit: String,
        branch: String,
    },
    TaskDone {
        task_id: String,
        request_id: String,
        slot_id: String,
        session_dir: String,
        result: Result<RunCapture, String>,
        attempts: Vec<ModelAttemptSummary>,
        attempt: u32,
        workspace: Option<WorkspaceFinished>,
    },
    Upload {
        task_id: String,
        role: String,
        digest: String,
        ok: bool,
    },
    UpdateProgress {
        offer_id: String,
        artifact_id: String,
        bytes_downloaded: u64,
    },
    UpdateFinished {
        offer_id: String,
        artifact_id: String,
        result: Result<(), UpdateWorkerError>,
    },
}

/// Programmatic options for embedding and tests. The default uses native TLS
/// roots and the real one-shot rungvx executor; extra roots only add trusted
/// anchors and never disable verification.
#[derive(Clone)]
pub struct NodeOptions {
    pub extra_root_der: Option<Vec<u8>>,
    pub executor: Option<Arc<dyn TaskExecutor>>,
    /// Whether the node advertises the "update" capability and processes
    /// update.* frames. `run --no-self-update` sets this to false.
    pub self_update: bool,
    /// Injectable update preparation hook for state-machine tests. When set,
    /// it replaces real download + executable preflight.
    pub update_preparer:
        Option<Arc<dyn Fn(&UpdateOffer) -> Result<(), UpdateWorkerError> + Send + Sync>>,
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self {
            extra_root_der: None,
            executor: None,
            self_update: true,
            update_preparer: None,
        }
    }
}

#[derive(Debug)]
pub enum RunOutcome {
    Stopped,
    Update(UpdateExit),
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

pub async fn run_node(paths: RuntimePaths) -> Result<RunOutcome, String> {
    run_node_with_options(paths, NodeOptions::default()).await
}

pub async fn run_node_with_options(
    paths: RuntimePaths,
    options: NodeOptions,
) -> Result<RunOutcome, String> {
    let lock = NodeLock::acquire(&paths)?;
    run_node_with_options_locked(paths, options, lock).await
}

/// Run the supervisor while the caller keeps the runtime lock alive across
/// bootstrap and run, avoiding a release/reacquire race or self-lock. The lock
/// is dropped before this function returns the outcome to the caller.
pub async fn run_node_with_options_locked(
    paths: RuntimePaths,
    options: NodeOptions,
    _lock: NodeLock,
) -> Result<RunOutcome, String> {
    let supervisor = Supervisor::open_with_options(paths, options).await?;
    supervisor.run().await
}

struct PendingTaskEnv {
    env: Vec<(String, SecretString, i64)>,
}

struct PendingProgress {
    request_id: String,
    attempt: u32,
    snapshot: Value,
    ts: i64,
    seq: u64,
    turn: Option<Value>,
}

fn progress_batch_frame(items: Vec<TaskProgressItem>, now: i64) -> Option<Frame> {
    if items.is_empty() {
        return None;
    }
    let body = serde_json::to_value(TaskProgressBatch { items }).ok()?;
    let frame = Frame::new(FrameKind::TaskProgress, fresh_mid(), now, None, body);
    frame.encode().ok().map(|_| frame)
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
    pending_workspaces: HashMap<(String, String), WorkspaceSpec>,
    pending_task_env: HashMap<(String, String), PendingTaskEnv>,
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
    scale_high_key: Option<(String, u64)>,
    scale_high_since_ms: Option<i64>,
    load_sampler: LoadSampler,
    last_load: Option<LoadReading>,
    last_load_report_ms: i64,
    scheduler_target_slots: Option<u64>,
    local_memory_frozen: bool,
    http: reqwest::Client,
    last_lease_request_ms: i64,
    tls_root: Option<Vec<u8>>,
    executor: Arc<dyn TaskExecutor>,
    downloads: HashMap<(String, u64), DownloadTracker>,
    download_retries: HashMap<(String, u64), DownloadRetryState>,
    progress_pending: BTreeMap<String, PendingProgress>,
    progress_seq: HashMap<String, u64>,
    last_progress_flush_ms: i64,
    self_update: bool,
    update_store: UpdateStore,
    update_offer: Option<UpdateOffer>,
    update_worker_artifact: Option<String>,
    update_connected: bool,
    update_draining: bool,
    update_restarting_sent: bool,
    update_retry_attempt: u32,
    update_retry_at_ms: Option<i64>,
    update_pending_failure: Option<UpdateStatus>,
    update_started_marker_written: bool,
    update_preparer:
        Option<Arc<dyn Fn(&UpdateOffer) -> Result<(), UpdateWorkerError> + Send + Sync>>,
}

#[derive(Default)]
struct DownloadTracker {
    pending: usize,
    downloaded: Vec<DownloadedArtifact>,
    failure: Option<(DownloadErrorKind, String)>,
}

#[derive(Default)]
struct DownloadRetryState {
    attempts: u32,
    integrity_failures: u32,
    next_at_ms: Option<i64>,
}

const DOWNLOAD_RETRY_BASE_MS: i64 = 2_000;
const DOWNLOAD_RETRY_MAX_MS: i64 = 30_000;
const DOWNLOAD_INTEGRITY_RETRY_LIMIT: u32 = 3;

fn download_retry_delay_ms(attempts: u32) -> i64 {
    let shift = attempts.saturating_sub(1).min(4);
    (DOWNLOAD_RETRY_BASE_MS << shift).min(DOWNLOAD_RETRY_MAX_MS)
}

fn download_failure_priority(kind: DownloadErrorKind) -> u8 {
    match kind {
        DownloadErrorKind::Integrity => 3,
        DownloadErrorKind::Auth => 2,
        DownloadErrorKind::Transient => 1,
    }
}

fn merge_download_failure(
    current: Option<(DownloadErrorKind, String)>,
    kind: DownloadErrorKind,
    message: String,
) -> (DownloadErrorKind, String) {
    match current {
        Some((old_kind, old_message))
            if download_failure_priority(old_kind) >= download_failure_priority(kind) =>
        {
            (old_kind, old_message)
        }
        _ => (kind, message),
    }
}

enum LoopOutcome {
    Disconnected,
    Drain,
    Update(UpdateExit),
}

impl Supervisor {
    #[cfg(test)]
    async fn open(paths: RuntimePaths) -> Result<Self, String> {
        Self::open_with_options(paths, NodeOptions::default()).await
    }

    async fn open_with_options(paths: RuntimePaths, options: NodeOptions) -> Result<Self, String> {
        paths.ensure_layout()?;
        let _ = cleanup_orphan_repos(&paths.sessions_dir());
        let node_id = load_or_create_node_id(&paths)?;
        let mut backend = BackendStore::open(&paths)?;
        let trusted_pub = load_connection(&paths)
            .ok()
            .flatten()
            .and_then(|connection| connection.trusted)
            .map(|trusted| trusted.scheduler_pub);
        if backend.repair_active_storage(trusted_pub.as_deref())? {
            eprintln!(
                "backend active revision files are missing/corrupt; cleared active state to re-download"
            );
        }
        let mut pool = ExecutorPool::open(&paths)?;
        pool.retain_active_only(
            backend
                .active()
                .map(|active| (active.backend_id.as_str(), active.revision)),
        )?;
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
            let recovered_workspace = record.workspace.clone().map(|mut ws| {
                ws.state = "failed".to_owned();
                if ws.error.is_empty() {
                    ws.error = "interrupted".to_owned();
                }
                ws
            });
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
                progress: None,
                workspace: recovered_workspace,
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
        let (update_store, update_pending_failure) =
            UpdateStore::open(&paths, fh_protocol::version::build_version(), now)?;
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
            pending_workspaces: HashMap::new(),
            pending_task_env: HashMap::new(),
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
            scale_high_key: None,
            scale_high_since_ms: None,
            load_sampler: LoadSampler::new(),
            last_load: None,
            last_load_report_ms: now,
            scheduler_target_slots: None,
            local_memory_frozen: false,
            http,
            last_lease_request_ms: 0,
            tls_root,
            executor,
            downloads: HashMap::new(),
            download_retries: HashMap::new(),
            progress_pending: BTreeMap::new(),
            progress_seq: HashMap::new(),
            last_progress_flush_ms: 0,
            self_update: options.self_update,
            update_store,
            update_offer: None,
            update_worker_artifact: None,
            update_connected: false,
            update_draining: false,
            update_restarting_sent: false,
            update_retry_attempt: 0,
            update_retry_at_ms: None,
            update_pending_failure,
            update_started_marker_written: false,
            update_preparer: options.update_preparer,
        })
    }

    fn refresh_snapshot(&mut self, state: &str, detail: Option<String>, retry_at: Option<i64>) {
        let now = now_ms();
        self.snapshot.heartbeat_ms = now;
        self.snapshot.draining = self.draining || self.update_draining;
        self.snapshot.update = self.update_store.snapshot();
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
        self.snapshot.load = self
            .last_load
            .as_ref()
            .map(|load| crate::snapshot::LoadSnapshot {
                cpu_percent: load.cpu_percent,
                memory_percent: load.memory_percent,
                memory_used_bytes: load.memory_used_bytes,
                memory_total_bytes: load.memory_total_bytes,
                sampled_at_ms: load.sampled_at_ms,
            });
        self.snapshot.pending_outbox = self.outbox.len();
        if let Err(error) = crate::snapshot::write_snapshot(&self.paths, &self.snapshot) {
            eprintln!("status snapshot write failed: {error}");
        }
    }

    async fn run(mut self) -> Result<RunOutcome, String> {
        let mut attempt: u32 = 0;
        loop {
            if self.draining {
                return self.drain_workers().await.map(|_| RunOutcome::Stopped);
            }
            let connection = load_connection(&self.paths)?.ok_or_else(|| {
                "scheduler is not configured; run fh-console config set first".to_owned()
            })?;
            let trusted = connection.trusted.clone().ok_or_else(|| {
                "scheduler keys are not pinned; run fh-console trust first".to_owned()
            })?;
            let api_key = read_api_key(&self.paths)?;
            if !self.update_started_marker_written {
                // Connection file, pins and apikey are readable here; a
                // relaunched update process signals liveness to the helper.
                let _ = update::write_started_marker(
                    &self.paths,
                    fh_protocol::version::build_version(),
                );
                self.update_started_marker_written = true;
            }
            self.refresh_snapshot("connecting", None, None);
            let handshake = wss::handshake_with_root_and_update(
                &connection.scheduler_url,
                &api_key,
                &self.node_id,
                now_ms(),
                self.tls_root.as_deref(),
                self.self_update,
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
            self.update_connected = true;
            self.update_offer = None;
            self.update_retry_at_ms = None;
            self.refresh_snapshot(
                "connected",
                Some(format!("session {}", ack.session_id)),
                None,
            );
            let mut startup = vec![self.backend_status_frame(now), self.capacity_frame(now)];
            if let Some(failure) = self.update_pending_failure.take() {
                if !failure.version.is_empty() && !failure.target.is_empty() {
                    startup.push(self.update_status_frame(
                        &failure.offer_id,
                        &failure.version,
                        &failure.target,
                        &failure.state,
                        &failure.reason,
                        failure.bytes_downloaded,
                        now,
                    ));
                }
                let _ = self.update_store.send_pending_failure();
            }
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
                    self.on_update_disconnected();
                    self.refresh_snapshot("backoff", Some("connection closed".into()), None);
                    attempt = attempt.saturating_add(1);
                    if self.wait_backoff(backoff_delay(attempt)).await {
                        self.draining = true;
                    }
                }
                LoopOutcome::Drain => {
                    return self.drain_workers().await.map(|_| RunOutcome::Stopped);
                }
                LoopOutcome::Update(exit) => return Ok(RunOutcome::Update(exit)),
            }
        }
    }

    fn on_update_disconnected(&mut self) {
        self.update_connected = false;
        self.update_offer = None;
        self.update_retry_at_ms = None;
        if self.update_draining {
            self.update_draining = false;
            let _ = self.update_store.revert_draining_to_staged();
        }
    }

    fn update_status_frame(
        &self,
        offer_id: &str,
        version: &str,
        target: &str,
        state: &str,
        reason: &str,
        bytes_downloaded: u64,
        now: i64,
    ) -> Frame {
        let body = UpdateStatus {
            offer_id: offer_id.to_owned(),
            version: version.to_owned(),
            target: target.to_owned(),
            state: state.to_owned(),
            reason: reason.to_owned(),
            bytes_downloaded,
        };
        Frame::new(
            FrameKind::UpdateStatus,
            fresh_mid(),
            now,
            None,
            serde_json::to_value(body).unwrap_or(Value::Null),
        )
    }

    fn current_update_status_frame(&self, now: i64, state: &str, reason: &str) -> Frame {
        let s = &self.update_store.state;
        self.update_status_frame(
            &s.offer_id,
            &s.target_version,
            &s.target,
            state,
            reason,
            s.bytes_downloaded,
            now,
        )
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
                    if let Some(exit) = self.tick(now, sender).await {
                        self.refresh_snapshot("disconnected", Some("updating".into()), None);
                        sender.close().await;
                        return Ok(LoopOutcome::Update(exit));
                    }
                    self.refresh_snapshot("connected", None, None);
                }
            }
        }
    }

    /// One local scale-up decision per tick. Keeps the high-water start time
    /// only for the current active backend/revision; the pool itself remains
    /// the source of truth for slot state and persistence.
    fn maybe_scale_active(&mut self, now: i64) -> Option<String> {
        let active = match self.backend.active().cloned() {
            Some(active) => active,
            None => {
                self.scale_high_key = None;
                self.scale_high_since_ms = None;
                return None;
            }
        };
        // Host load guard: memory first (80/50 hysteresis), CPU second
        // (<= 75). With no sample at all keep the legacy local behavior.
        let high_water =
            self.pool
                .high_water_reached(&active.backend_id, active.revision, &self.policy);
        if let Some(load) = &self.last_load {
            let memory_ok =
                !self.local_memory_frozen && load.memory_percent < SCALE_MEM_LOW_PERCENT;
            let cpu_ok = load.cpu_percent <= SCALE_CPU_LOW_PERCENT;
            if !(memory_ok && cpu_ok) {
                let key = (active.backend_id.clone(), active.revision);
                if high_water && self.scale_high_key.as_ref() != Some(&key) {
                    eprintln!(
                        "executor scale up skipped: host load guard (memory={}%, cpu={}%, frozen={})",
                        load.memory_percent, load.cpu_percent, self.local_memory_frozen
                    );
                    self.scale_high_key = Some(key);
                }
                self.scale_high_since_ms = None;
                return None;
            }
        }
        if !high_water {
            self.scale_high_key = None;
            self.scale_high_since_ms = None;
            return None;
        }
        let key = (active.backend_id.clone(), active.revision);
        if self.scale_high_key.as_ref() != Some(&key) {
            self.scale_high_key = Some(key);
            self.scale_high_since_ms = Some(now);
            return None;
        }
        let since = match self.scale_high_since_ms {
            Some(since) => since,
            None => {
                self.scale_high_since_ms = Some(now);
                return None;
            }
        };
        match self.pool.maybe_scale_up(
            &active.backend_id,
            active.revision,
            &self.policy,
            Some(since),
            now,
        ) {
            Ok(Some(slot_id)) => {
                eprintln!(
                    "executor scale up: {} ({}:{})",
                    slot_id, active.backend_id, active.revision
                );
                self.scale_high_since_ms = Some(now);
                Some(slot_id)
            }
            Ok(None) => None,
            Err(error) => {
                eprintln!("executor scale up failed: {error}");
                self.scale_high_key = None;
                self.scale_high_since_ms = None;
                None
            }
        }
    }

    fn load_update_frame(&self, reading: &LoadReading, now: i64) -> Option<Frame> {
        if now.saturating_sub(self.last_load_report_ms) < LOAD_REPORT_INTERVAL_MS {
            return None;
        }
        let body = LoadUpdate {
            node_id: self.node_id.clone(),
            cpu_percent: reading.cpu_percent.min(100),
            memory_percent: reading.memory_percent.min(100),
            memory_used_bytes: reading.memory_used_bytes.min(reading.memory_total_bytes),
            memory_total_bytes: reading.memory_total_bytes,
            ts: now,
        };
        let body = serde_json::to_value(body).ok()?;
        Some(Frame::new(
            FrameKind::LoadUpdate,
            fresh_mid(),
            now,
            None,
            body,
        ))
    }

    async fn tick(&mut self, now: i64, sender: &mut WsSender) -> Option<UpdateExit> {
        self.creds.remove_expired(now);
        self.pending_workspaces.retain(|_, spec| !spec.expired(now));
        self.pending_task_env
            .retain(|_, pending| pending.env.iter().any(|(_, _, exp)| *exp > now));
        if let Some(reading) = self.load_sampler.sample(now) {
            self.local_memory_frozen =
                next_memory_frozen(self.local_memory_frozen, reading.memory_percent);
            self.last_load = Some(reading);
        }
        let mut frames = self.due_remove_frames(now);
        if self.update_draining {
            frames.extend(self.update_retry_or_progress_frames(now));
        } else {
            if let Some(active) = self.backend.active().cloned() {
                let _ = self.maybe_scale_active(now);
                let min_live = self.scheduler_target_slots.unwrap_or(1).max(1) as usize;
                let _ = self.pool.shrink_idle(
                    &active.backend_id,
                    active.revision,
                    now,
                    self.policy.idle_timeout_ms,
                    min_live,
                );
            }
            frames.extend(self.update_retry_or_progress_frames(now));
        }
        let mut exit = None;
        if self.update_draining {
            exit = self.maybe_commit_update_restart(now, &mut frames);
        }
        frames.push(self.capacity_frame(now));
        if let Some(reading) = self.last_load.clone() {
            if let Some(frame) = self.load_update_frame(&reading, now) {
                self.last_load_report_ms = now;
                frames.push(frame);
            }
        }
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
        frames.extend(self.take_progress_frames(now));
        frames.extend(self.download_retry_frames(now));
        for frame in frames {
            if sender.send(&frame).await.is_err() {
                break;
            }
        }
        exit
    }

    fn take_progress_frames(&mut self, now: i64) -> Vec<Frame> {
        if self.progress_pending.is_empty() {
            return Vec::new();
        }
        if now.saturating_sub(self.last_progress_flush_ms)
            < crate::progress::PROGRESS_POLL_MS as i64
        {
            return Vec::new();
        }
        self.last_progress_flush_ms = now;
        let pending = std::mem::take(&mut self.progress_pending);
        let items: Vec<TaskProgressItem> = pending
            .into_iter()
            .map(|(task_id, item)| TaskProgressItem {
                task_id,
                request_id: item.request_id,
                seq: item.seq,
                attempt: item.attempt,
                kind: "snapshot".to_owned(),
                ts: item.ts,
                turn: item.turn,
                snapshot: item.snapshot,
            })
            .collect();
        let mut frames = Vec::new();
        let mut batch: Vec<TaskProgressItem> = Vec::new();
        for item in items {
            if batch.len() >= crate::progress::PROGRESS_MAX_ITEMS {
                frames.extend(progress_batch_frame(std::mem::take(&mut batch), now));
            }
            let mut candidate = batch.clone();
            candidate.push(item.clone());
            let size = serde_json::to_vec(&TaskProgressBatch { items: candidate })
                .map(|bytes| bytes.len())
                .unwrap_or(usize::MAX);
            if !batch.is_empty() && size > crate::progress::PROGRESS_BATCH_TARGET_BYTES {
                frames.extend(progress_batch_frame(std::mem::take(&mut batch), now));
            }
            batch.push(item);
        }
        if !batch.is_empty() {
            frames.extend(progress_batch_frame(batch, now));
        }
        frames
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
        let mut slots = if self.update_draining {
            Vec::new()
        } else {
            self.pool.capacity_slots()
        };
        let active_ready = self.backend.active().cloned().filter(|active| {
            self.backend
                .record(&active.backend_id, active.revision)
                .is_some_and(|record| {
                    !record.retired && matches!(record.state.as_str(), "active" | "installed")
                })
        });
        match active_ready {
            Some(active) => slots.retain(|slot| {
                slot.backend_id == active.backend_id && slot.revision == active.revision
            }),
            None => slots.clear(),
        }
        let body = CapacityUpdate {
            node_id: self.node_id.clone(),
            slots,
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
            FrameKind::WorkspaceGrant => {
                verify_control_signature(
                    "workspace.grant",
                    &frame.mid,
                    frame.ts,
                    &frame.body,
                    &self.scheduler_pub,
                )
                .map_err(|_| "protocol: unauthorized".to_owned())?;
                let body: WorkspaceGrant = parse_body(&frame.body)?;
                self.handle_workspace_grant(body, now);
                Ok(Vec::new())
            }
            FrameKind::TaskCredential => {
                verify_control_signature(
                    "task.credential",
                    &frame.mid,
                    frame.ts,
                    &frame.body,
                    &self.scheduler_pub,
                )
                .map_err(|_| "protocol: unauthorized".to_owned())?;
                let body: TaskCredential = parse_body(&frame.body)?;
                self.handle_task_credential(body, now);
                Ok(Vec::new())
            }
            FrameKind::WorkspaceReady => Ok(Vec::new()),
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
            FrameKind::ScaleCommand => self.handle_scale_command(frame, now),
            FrameKind::UpdateOffer => self.handle_update_offer(frame, now),
            FrameKind::UpdateWithdraw => self.handle_update_withdraw(frame, now),
            FrameKind::UpdateStatus => Ok(Vec::new()),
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

    fn active_update_tasks(&self) -> bool {
        self.tasks
            .snapshot()
            .iter()
            .any(|t| matches!(t.state.as_str(), "accepted" | "running" | "finishing"))
    }

    fn update_retry_or_progress_frames(&mut self, now: i64) -> Vec<Frame> {
        if !self.self_update || self.update_draining {
            return Vec::new();
        }
        if self.update_store.state.state != "downloading" || self.update_worker_artifact.is_some() {
            return Vec::new();
        }
        let Some(offer) = self.update_offer.clone() else {
            return Vec::new();
        };
        if self.update_retry_at_ms.is_some_and(|at| at > now) {
            return Vec::new();
        }
        if offer.expires_at <= now {
            let _ = self.update_store.mark_auth_expired();
            self.update_offer = None;
            self.update_retry_at_ms = None;
            self.update_worker_artifact = None;
            if self.update_connected {
                return vec![self.current_update_status_frame(now, "failed", "auth_expired")];
            }
            return Vec::new();
        }
        self.update_retry_at_ms = None;
        self.spawn_update_worker(&offer);
        Vec::new()
    }

    fn spawn_update_worker(&mut self, offer: &UpdateOffer) {
        let artifact_id = offer.artifact_id.clone();
        let offer_id = offer.offer_id.clone();
        self.update_worker_artifact = Some(artifact_id.clone());
        let paths = self.paths.clone();
        let client = self.http.clone();
        let tx = self.worker_tx.clone();
        let offer_clone = offer.clone();
        if let Some(preparer) = self.update_preparer.clone() {
            let offer_for_worker = offer.clone();
            tokio::spawn(async move {
                let result = tokio::task::spawn_blocking(move || preparer(&offer_for_worker))
                    .await
                    .unwrap_or(Err(UpdateWorkerError::Permanent("precheck_failed")));
                let _ = tx.send(WorkerEvent::UpdateFinished {
                    offer_id,
                    artifact_id,
                    result,
                });
            });
            return;
        }
        let staged = update::package_path(&paths, &artifact_id);
        let use_existing = staged.is_file();
        let current_exe = std::env::current_exe().ok();
        tokio::spawn(async move {
            let result: Result<(), UpdateWorkerError> = if use_existing {
                let version = offer_clone.version.clone();
                let digest = offer_clone.digest.clone();
                let size = offer_clone.size;
                match tokio::task::spawn_blocking(move || {
                    let exe = current_exe.ok_or(UpdateWorkerError::Permanent("precheck_failed"))?;
                    update::verify_and_precheck_staged(&exe, &staged, &digest, size, &version)
                })
                .await
                {
                    Ok(result) => result,
                    Err(_) => Err(UpdateWorkerError::Permanent("precheck_failed")),
                }
            } else {
                let progress_tx = tx.clone();
                let progress_offer = offer_id.clone();
                let progress_artifact = artifact_id.clone();
                let expected_size = offer_clone.size;
                let mut last_emit: Option<std::time::Instant> = None;
                let downloaded =
                    update::download_update_package(&client, &paths, &offer_clone, |bytes| {
                        let should_emit = match last_emit {
                            None => true,
                            Some(last) => {
                                last.elapsed() >= Duration::from_millis(500)
                                    || bytes == expected_size
                            }
                        };
                        if should_emit {
                            last_emit = Some(std::time::Instant::now());
                            let _ = progress_tx.send(WorkerEvent::UpdateProgress {
                                offer_id: progress_offer.clone(),
                                artifact_id: progress_artifact.clone(),
                                bytes_downloaded: bytes,
                            });
                        }
                    })
                    .await;
                match downloaded {
                    Ok(staged_path) => {
                        let version = offer_clone.version.clone();
                        match tokio::task::spawn_blocking(move || {
                            let exe = current_exe
                                .ok_or(UpdateWorkerError::Permanent("precheck_failed"))?;
                            update::precheck_update_package(&exe, &staged_path, &version)
                        })
                        .await
                        {
                            Ok(result) => result,
                            Err(_) => Err(UpdateWorkerError::Permanent("precheck_failed")),
                        }
                    }
                    Err(error) => Err(error),
                }
            };
            let _ = tx.send(WorkerEvent::UpdateFinished {
                offer_id,
                artifact_id,
                result,
            });
        });
    }

    fn begin_update_draining(&mut self, now: i64) -> Result<Vec<Frame>, String> {
        self.update_store.mark_draining()?;
        self.update_draining = true;
        self.update_retry_at_ms = None;
        Ok(vec![
            self.current_update_status_frame(now, "draining", ""),
            self.capacity_frame(now),
        ])
    }

    fn maybe_commit_update_restart(
        &mut self,
        now: i64,
        frames: &mut Vec<Frame>,
    ) -> Option<UpdateExit> {
        if self.update_restarting_sent || self.active_update_tasks() {
            return None;
        }
        let offer = self.update_offer.clone()?;
        if self.update_store.state.state != "draining"
            || self.update_store.state.target_version != offer.version
            || self.update_store.state.artifact_id != offer.artifact_id
        {
            return None;
        }
        let staged_path = update::package_path(&self.paths, &offer.artifact_id);
        let sized = std::fs::metadata(&staged_path)
            .map(|meta| meta.len() == offer.size)
            .unwrap_or(false);
        if !sized {
            let _ = self.update_store.mark_permanent_failure("staging_failed");
            self.update_draining = false;
            self.update_offer = None;
            self.update_worker_artifact = None;
            if self.update_connected {
                frames.push(self.current_update_status_frame(now, "failed", "staging_failed"));
            }
            return None;
        }
        if self.update_store.mark_restarting().is_err() {
            return None;
        }
        self.update_restarting_sent = true;
        frames.push(self.current_update_status_frame(now, "restarting", ""));
        Some(UpdateExit {
            version: offer.version,
            digest: offer.digest,
            staged_path,
        })
    }

    fn handle_update_offer(&mut self, frame: &Frame, now: i64) -> Result<Vec<Frame>, String> {
        if !self.self_update {
            return Ok(Vec::new());
        }
        verify_control_signature(
            "update.offer",
            &frame.mid,
            frame.ts,
            &frame.body,
            &self.scheduler_pub,
        )
        .map_err(|_| "protocol: unauthorized".to_owned())?;
        let offer: UpdateOffer = parse_body(&frame.body)?;
        let suppressed_version = self.update_store.state.suppressed_version.clone();
        let suppressed_artifact = self.update_store.state.suppressed_artifact_id.clone();
        if let Err(reason) = update::validate_offer(
            &offer,
            now,
            fh_protocol::version::build_version(),
            fh_protocol::version::build_target(),
            &suppressed_version,
            &suppressed_artifact,
        ) {
            eprintln!("ignored update.offer: {reason}");
            return Ok(Vec::new());
        }
        if self.update_restarting_sent || self.update_store.state.state == "restarting" {
            return Ok(Vec::new());
        }
        if self.update_draining {
            if self.update_store.state.target_version == offer.version
                && self.update_store.state.artifact_id == offer.artifact_id
            {
                self.update_store.refresh_offer(&offer)?;
                self.update_offer = Some(offer);
            }
            return Ok(Vec::new());
        }
        if self.update_store.state.artifact_id == offer.artifact_id
            && self.update_worker_artifact.as_deref() == Some(offer.artifact_id.as_str())
        {
            // A worker launched under an earlier offer continues resuming the
            // same artifact; only the offer/token binding is refreshed.
            self.update_store.refresh_offer(&offer)?;
            self.update_offer = Some(offer);
            self.update_retry_at_ms = None;
            return Ok(Vec::new());
        }
        let staged = update::package_path(&self.paths, &offer.artifact_id);
        let part = update::part_path(&self.paths, &offer.artifact_id);
        let initial_bytes = if staged.is_file() {
            std::fs::metadata(&staged)
                .map(|m| m.len().min(offer.size))
                .unwrap_or(0)
        } else {
            std::fs::metadata(&part)
                .map(|m| m.len().min(offer.size))
                .unwrap_or(0)
        };
        self.update_store.accept_offer(&offer, initial_bytes)?;
        self.update_offer = Some(offer.clone());
        self.update_retry_attempt = 0;
        self.update_retry_at_ms = None;
        // Any in-flight worker for a different artifact is stale; its late
        // events are ignored and cleaned up by artifact mismatch.
        self.update_worker_artifact = None;
        self.spawn_update_worker(&offer);
        Ok(vec![self.current_update_status_frame(
            now,
            "downloading",
            "",
        )])
    }

    fn handle_update_withdraw(&mut self, frame: &Frame, now: i64) -> Result<Vec<Frame>, String> {
        if !self.self_update {
            return Ok(Vec::new());
        }
        verify_control_signature(
            "update.withdraw",
            &frame.mid,
            frame.ts,
            &frame.body,
            &self.scheduler_pub,
        )
        .map_err(|_| "protocol: unauthorized".to_owned())?;
        let withdraw: UpdateWithdraw = parse_body(&frame.body)?;
        if self.update_restarting_sent || self.update_store.state.state == "restarting" {
            return Ok(Vec::new());
        }
        let active_match = !self.update_store.state.target_version.is_empty()
            && self.update_store.state.target_version == withdraw.version
            && self.update_store.state.artifact_id == withdraw.artifact_id;
        if active_match {
            let s = self.update_store.state.clone();
            self.update_draining = false;
            self.update_offer = None;
            self.update_retry_at_ms = None;
            self.update_worker_artifact = None;
            self.update_store.clear_for_withdraw(&withdraw.reason)?;
            let mut frames = Vec::new();
            if !s.offer_id.is_empty() {
                frames.push(self.update_status_frame(
                    &s.offer_id,
                    &s.target_version,
                    &s.target,
                    "idle",
                    "withdrawn",
                    0,
                    now,
                ));
            }
            frames.push(self.capacity_frame(now));
            return Ok(frames);
        }
        if withdraw.reason == "version_deleted"
            && self.update_store.state.suppressed_version == withdraw.version
        {
            self.update_store.state.suppressed_version.clear();
            self.update_store.state.suppressed_artifact_id.clear();
            let _ = self.update_store.save();
        } else if !self.update_store.state.suppressed_artifact_id.is_empty()
            && self.update_store.state.suppressed_artifact_id == withdraw.artifact_id
        {
            self.update_store
                .clear_suppressed_for(&withdraw.artifact_id)?;
        }
        if self.update_store.state.target_version == withdraw.version
            && self.update_store.state.artifact_id == withdraw.artifact_id
        {
            self.update_store.clear_for_withdraw(&withdraw.reason)?;
        }
        Ok(Vec::new())
    }

    fn scale_ack_frame(
        &self,
        cmd: &ScaleCommand,
        status: &str,
        reason: Option<&str>,
        now: i64,
    ) -> Frame {
        let body = ScaleAck {
            command_id: cmd.command_id.clone(),
            backend_id: cmd.backend_id.clone(),
            revision: cmd.revision,
            status: status.to_owned(),
            target_slots: cmd.target_slots,
            max_slots: cmd.max_slots,
            reason: reason.map(str::to_owned),
        };
        Frame::new(
            FrameKind::ScaleAck,
            fresh_mid(),
            now,
            None,
            serde_json::to_value(body).unwrap_or(Value::Null),
        )
    }

    fn handle_scale_command(&mut self, frame: &Frame, now: i64) -> Result<Vec<Frame>, String> {
        verify_control_signature(
            "scale.command",
            &frame.mid,
            frame.ts,
            &frame.body,
            &self.scheduler_pub,
        )
        .map_err(|_| "protocol: unauthorized".to_owned())?;
        let cmd: ScaleCommand = parse_body(&frame.body)?;
        if self.update_draining {
            return Ok(vec![self.scale_ack_frame(
                &cmd,
                "rejected",
                Some("update_draining"),
                now,
            )]);
        }
        if !valid_scale_command_id(&cmd.command_id) {
            return Ok(vec![self.scale_ack_frame(
                &cmd,
                "rejected",
                Some("invalid_scale_command"),
                now,
            )]);
        }
        let active_matches = self.backend.active().is_some_and(|active| {
            active.backend_id == cmd.backend_id && active.revision == cmd.revision
        }) && !self.backend.is_tombstoned(&cmd.backend_id, cmd.revision)
            && self
                .backend
                .record(&cmd.backend_id, cmd.revision)
                .is_some_and(|record| !record.retired);
        if !active_matches {
            return Ok(vec![self.scale_ack_frame(
                &cmd,
                "rejected",
                Some("revision_mismatch"),
                now,
            )]);
        }
        if cmd.target_slots < MIN_SCALE_SLOTS
            || cmd.target_slots > cmd.max_slots
            || cmd.max_slots > MAX_SCALE_SLOTS
        {
            return Ok(vec![self.scale_ack_frame(
                &cmd,
                "rejected",
                Some("scale_limit_exceeded"),
                now,
            )]);
        }
        match self.pool.set_target_slots(
            &cmd.backend_id,
            cmd.revision,
            cmd.target_slots as usize,
            now,
        ) {
            Ok(outcome) => {
                self.policy.max_slots = cmd.max_slots as usize;
                self.scheduler_target_slots = Some(cmd.target_slots);
                self.scale_high_key = None;
                self.scale_high_since_ms = None;
                eprintln!(
                    "executor scale command applied: {} target={} max={} added={} removed_ready={} draining={}",
                    cmd.command_id,
                    cmd.target_slots,
                    cmd.max_slots,
                    outcome.added,
                    outcome.removed_ready,
                    outcome.marked_draining
                );
                Ok(vec![
                    self.scale_ack_frame(&cmd, "applied", None, now),
                    self.capacity_frame(now),
                ])
            }
            Err(error) => Ok(vec![self.scale_ack_frame(
                &cmd,
                "rejected",
                Some(&error),
                now,
            )]),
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
                // A reconnect re-offers the active backend. When this revision is
                // already installed/active its staged copy is gone, so reporting
                // non-inline artifacts as missing would trigger an impossible
                // download.grant (manifest_staged fails). Report none missing.
                let already_present = self
                    .backend
                    .record(&manifest.backend_id, manifest.revision)
                    .is_some_and(|record| matches!(record.state.as_str(), "installed" | "active"));
                let missing: Vec<String> = if already_present {
                    Vec::new()
                } else {
                    manifest
                        .artifacts
                        .iter()
                        .filter(|a| a.transport != "inline")
                        .map(|a| format!("{}:{}", a.role, a.name))
                        .collect()
                };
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
        let key = (grant.backend_id.clone(), grant.revision);
        if self
            .downloads
            .get(&key)
            .is_some_and(|tracker| tracker.pending > 0)
        {
            // Reconnect re-offers the active backend and triggers another
            // download.grant while the previous workers are still running.
            // Never start a second writer for the same .part files.
            return Ok(());
        }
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
        if grant.artifacts.is_empty() {
            return Ok(());
        }
        let staging = self.backend.staging_dir(grant.revision);
        {
            let tracker = self.downloads.entry(key.clone()).or_default();
            tracker.downloaded.clear();
            tracker.failure = None;
            tracker.pending = grant.artifacts.len();
        }
        if let Some(state) = self.download_retries.get_mut(&key) {
            state.next_at_ms = None;
        }
        let mut planned: Vec<(
            String,
            String,
            String,
            u64,
            std::path::PathBuf,
            std::path::PathBuf,
            String,
            String,
        )> = Vec::new();
        for item in &grant.artifacts {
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
            planned.push((
                item.url.clone(),
                item.token.clone(),
                artifact.digest,
                artifact.size,
                part,
                final_path,
                artifact.role,
                artifact.name,
            ));
        }
        let _ = manifest;
        for (url, token, digest, size, part, final_path, role, name) in planned {
            let tx = self.worker_tx.clone();
            let client = self.http.clone();
            let token = SecretString::new(token);
            let backend_id = key.0.clone();
            let revision = key.1;
            tokio::spawn(async move {
                let started = std::time::Instant::now();
                let existing_ok = if tokio::fs::metadata(&final_path)
                    .await
                    .is_ok_and(|meta| meta.len() == size)
                {
                    let hash_path = final_path.clone();
                    let expected = digest.clone();
                    matches!(
                        tokio::task::spawn_blocking(move || crate::backend::sha256_file(&hash_path))
                            .await,
                        Ok(Ok((actual, bytes))) if actual == expected && bytes == size
                    )
                } else {
                    false
                };
                let result = if existing_ok {
                    let _ = tokio::fs::remove_file(&part).await;
                    Ok(size)
                } else {
                    let _ = tokio::fs::remove_file(&final_path).await;
                    match fetch_artifact(&client, &url, &token, &part, &digest, size).await {
                        Ok(outcome) => match tokio::fs::rename(&part, &final_path).await {
                            Ok(()) => Ok(outcome.bytes),
                            Err(error) => Err((
                                DownloadErrorKind::Transient,
                                format!("install artifact: {error}"),
                            )),
                        },
                        Err(error) => Err((error.kind, error.message)),
                    }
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
                // A new active revision starts from the local defaults; the
                // scheduler reconciles target/max from its desired table.
                self.scheduler_target_slots = None;
                self.policy = ScalePolicy::default();
                self.scale_high_key = None;
                self.scale_high_since_ms = None;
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

    fn handle_workspace_grant(&mut self, body: WorkspaceGrant, now: i64) {
        if body.conn_id != self.conn_id {
            return;
        }
        match WorkspaceSpec::from_grant(body, now) {
            Ok(spec) => {
                if self.pending_workspaces.len() >= 64
                    && !self
                        .pending_workspaces
                        .contains_key(&(spec.task_id.clone(), spec.request_id.clone()))
                {
                    return;
                }
                self.pending_workspaces
                    .insert((spec.task_id.clone(), spec.request_id.clone()), spec);
            }
            Err(error) => {
                eprintln!("workspace grant rejected: {error}");
            }
        }
    }

    fn handle_task_credential(&mut self, body: TaskCredential, now: i64) {
        if body.conn_id != self.conn_id || body.task_id.is_empty() || body.request_id.is_empty() {
            return;
        }
        let mut env = Vec::new();
        for item in body.env {
            let valid_name = !item.name.is_empty()
                && item.name.len() <= 128
                && item.name.bytes().enumerate().all(|(i, b)| {
                    b.is_ascii_uppercase()
                        || b == b'_'
                        || (i > 0 && (b.is_ascii_lowercase() || b.is_ascii_digit()))
                });
            if valid_name && !item.value.is_empty() && item.expires_at > now {
                env.push((item.name, SecretString::new(item.value), item.expires_at));
            }
        }
        if !env.is_empty() {
            if self.pending_task_env.len() >= 64
                && !self
                    .pending_task_env
                    .contains_key(&(body.task_id.clone(), body.request_id.clone()))
            {
                return;
            }
            self.pending_task_env.insert(
                (body.task_id.clone(), body.request_id.clone()),
                PendingTaskEnv { env },
            );
        }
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
        if self.draining || self.update_draining {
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
                let _ = self
                    .backend
                    .repair_active_storage(Some(&self.scheduler_pub));
                return Ok(vec![self.reject_task(
                    now,
                    &task_id,
                    &request_id,
                    "backend_not_active",
                )]);
            }
        };
        if !assign.models.is_empty() && !valid_task_candidates(&assign.models) {
            return Ok(vec![self.reject_task(
                now,
                &task_id,
                &request_id,
                "invalid_task_models",
            )]);
        }
        if let Some(n) = assign.max_turns {
            if !(1..=TASK_MAX_TURNS_LIMIT).contains(&n) {
                return Ok(vec![self.reject_task(
                    now,
                    &task_id,
                    &request_id,
                    "invalid_max_turns",
                )]);
            }
        }
        let task_max_turns = assign.max_turns.unwrap_or(TASK_MAX_TURNS_DEFAULT);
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
        let workspace_spec = self
            .pending_workspaces
            .remove(&(task_id.clone(), request_id.clone()));
        let task_env = self
            .pending_task_env
            .remove(&(task_id.clone(), request_id.clone()))
            .map(|pending| pending.env)
            .unwrap_or_default();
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
        let base_session_dir = self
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
            session_dir: Some(base_session_dir.display().to_string()),
            detail: None,
            workspace: None,
        })?;
        let accepted = response(
            FrameKind::TaskAccepted,
            now,
            &json!({"task_id": task_id, "request_id": request_id, "sandbox": slot_id}),
        );
        let task_level_models = !assign.models.is_empty();
        let mut attempts_plan: Vec<PreparedAttempt> = Vec::new();
        let mut runnable = 0usize;
        if !task_level_models {
            let env = manifest.model.api_key_env.clone();
            let Some(credential) = self.creds.valid(&env, now) else {
                let mut frames = vec![accepted];
                frames.push(self.finish_local_failure(
                    &task_id,
                    &request_id,
                    &slot_id,
                    &base_session_dir,
                    "credential unavailable or expired",
                    now,
                )?);
                frames.push(self.capacity_frame(now));
                return Ok(frames);
            };
            attempts_plan.push(PreparedAttempt::Run {
                candidate: TaskModelCandidate {
                    model_id: 0,
                    provider_id: 0,
                    api_base: manifest.model.api_base.clone(),
                    model: manifest.model.model.clone(),
                    provider: manifest.model.provider.clone(),
                    api_key_env: env,
                },
                credential,
                model_override: None,
            });
        } else {
            for candidate in &assign.models {
                match self.creds.valid(&candidate.api_key_env, now) {
                    Some(credential) => {
                        runnable += 1;
                        attempts_plan.push(PreparedAttempt::Run {
                            model_override: Some(TaskModelOverride {
                                api_base: candidate.api_base.clone(),
                                model: candidate.model.clone(),
                                provider: candidate.provider.clone(),
                                api_key_env: candidate.api_key_env.clone(),
                            }),
                            candidate: candidate.clone(),
                            credential,
                        });
                    }
                    None => attempts_plan.push(PreparedAttempt::Skipped(candidate.clone())),
                }
            }
            if runnable == 0 {
                let mut frames = vec![accepted];
                frames.push(self.finish_local_failure(
                    &task_id,
                    &request_id,
                    &slot_id,
                    &base_session_dir,
                    "credential unavailable or expired",
                    now,
                )?);
                frames.push(self.capacity_frame(now));
                return Ok(frames);
            }
        }
        let config = TaskDriverConfig {
            rungvx: runner,
            image,
            binary: workload,
            effective_template: self.backend.revision_dir(assign.revision).join("effective"),
            api_key_env: manifest.model.api_key_env.clone(),
            host_ca_certs: true,
        };
        let (cancel_tx, cancel_rx) = oneshot::channel();
        self.cancels.insert(task_id.clone(), cancel_tx);
        let tx = self.worker_tx.clone();
        let started_task_id = task_id.clone();
        let (done_task, done_request, done_slot) =
            (task_id.clone(), request_id.clone(), slot_id.clone());
        let deadline_ms = assign.deadline_ms.max(1) as u64;
        let envelope_line = assign.envelope.clone();
        let gateway_key = assign.gateway_key.clone();
        let executor = self.executor.clone();
        let runtime_root = self.paths.root().to_path_buf();
        let git_bin = std::env::var("FH_GIT_BIN").unwrap_or_else(|_| "git".to_owned());
        tokio::spawn(async move {
            let total_deadline = tokio::time::Instant::now() + Duration::from_millis(deadline_ms);
            let mut attempts_meta: Vec<ModelAttemptSummary> = Vec::new();
            let mut final_result: Result<RunCapture, String> =
                Err("no model candidate executed".to_owned());
            let mut final_session_dir = base_session_dir.clone();
            let mut started_sent = false;
            let mut final_attempt: u32 = 0;
            let mut cancel_pending = true;
            let mut cancel_rx = cancel_rx;
            let mut workspace_outcome: Option<WorkspaceFinished> = None;
            let mut workspace_ready_sent = false;
            for (index, attempt) in attempts_plan.into_iter().enumerate() {
                match attempt {
                    PreparedAttempt::Skipped(candidate) => {
                        attempts_meta.push(ModelAttemptSummary {
                            model_id: candidate.model_id,
                            model: candidate.model,
                            provider: candidate.provider,
                            exit_code: -1,
                            elapsed_ms: 0,
                            timed_out: false,
                            cancelled: false,
                            status: "skipped_credential".to_owned(),
                        });
                    }
                    PreparedAttempt::Run {
                        candidate,
                        credential,
                        model_override,
                    } => {
                        if cancel_pending {
                            match cancel_rx.try_recv() {
                                Ok(()) | Err(oneshot::error::TryRecvError::Closed) => {
                                    cancel_pending = false;
                                }
                                Err(oneshot::error::TryRecvError::Empty) => {}
                            }
                        }
                        if !cancel_pending {
                            break;
                        }
                        let remaining =
                            total_deadline.saturating_duration_since(tokio::time::Instant::now());
                        if remaining.is_zero() {
                            break;
                        }
                        let attempt_dir = base_session_dir.join(format!("attempt-{index}"));
                        final_session_dir = attempt_dir.clone();
                        let mut prepared_workspace: Option<PreparedWorkspace> = None;
                        if let Some(ws_spec) = &workspace_spec {
                            match prepare_workspace(ws_spec, &attempt_dir, &runtime_root, &git_bin)
                                .await
                            {
                                Ok(prepared) => {
                                    if !workspace_ready_sent {
                                        workspace_ready_sent = true;
                                        let _ = tx.send(WorkerEvent::WorkspaceReady {
                                            task_id: done_task.clone(),
                                            request_id: done_request.clone(),
                                            workspace_id: ws_spec.workspace_id.clone(),
                                            base_commit: prepared.base_commit.clone(),
                                            branch: prepared.branch.clone(),
                                        });
                                    }
                                    prepared_workspace = Some(prepared);
                                }
                                Err(error) => {
                                    cleanup_workspace(&attempt_dir);
                                    workspace_outcome = Some(WorkspaceFinished {
                                        workspace_id: ws_spec.workspace_id.clone(),
                                        state: "failed".to_owned(),
                                        base_commit: String::new(),
                                        head_commit: String::new(),
                                        branch: ws_spec.branch.clone(),
                                        error: error.clone(),
                                    });
                                    final_attempt = index as u32;
                                    final_result = Err(format!("workspace: {error}"));
                                    break;
                                }
                            }
                        }
                        let extra_env: Vec<(String, SecretString)> = task_env
                            .iter()
                            .map(|(name, value, _)| (name.clone(), value.clone()))
                            .collect();
                        let spec = TaskSpec {
                            session_dir: attempt_dir.clone(),
                            envelope_line: envelope_line.clone(),
                            gateway_key: gateway_key.clone(),
                            credential: Some(credential),
                            deadline: remaining,
                            model_override,
                            max_turns: Some(task_max_turns),
                            extra_env,
                        };
                        final_attempt = index as u32;
                        let monitor_cb_task = done_task.clone();
                        let monitor_cb_request = done_request.clone();
                        let monitor_cb_tx = tx.clone();
                        let attempt_index = index as u32;
                        let monitor_handle = crate::progress::spawn_progress_monitor(
                            attempt_dir.clone(),
                            done_task.clone(),
                            attempt_index,
                            candidate.model.clone(),
                            candidate.provider.clone(),
                            move |snapshot, captured_at| {
                                let _ = monitor_cb_tx.send(WorkerEvent::Progress {
                                    task_id: monitor_cb_task.clone(),
                                    request_id: monitor_cb_request.clone(),
                                    attempt: attempt_index,
                                    snapshot,
                                    captured_at,
                                });
                            },
                        );
                        let (child_cancel_tx, child_cancel_rx) = oneshot::channel();
                        let on_started: Option<Box<dyn FnOnce() + Send>> = if !started_sent {
                            started_sent = true;
                            let started_tx = tx.clone();
                            let started_task = started_task_id.clone();
                            Some(Box::new(move || {
                                let _ = started_tx.send(WorkerEvent::TaskStarted {
                                    task_id: started_task,
                                });
                            }))
                        } else {
                            None
                        };
                        let started_at = std::time::Instant::now();
                        let result = {
                            let run =
                                executor.run(config.clone(), spec, child_cancel_rx, on_started);
                            tokio::pin!(run);
                            tokio::select! {
                                res = &mut run => res,
                                _ = &mut cancel_rx => {
                                    cancel_pending = false;
                                    let _ = child_cancel_tx.send(());
                                    run.await
                                }
                            }
                        };
                        monitor_handle.abort();
                        let _ = monitor_handle.await;
                        let elapsed_ms = started_at.elapsed().as_millis() as u64;
                        let (exit_code, timed_out, cancelled, succeeded) = match &result {
                            Ok(capture) => (
                                if capture.timed_out {
                                    -1
                                } else {
                                    capture.exit_code
                                },
                                capture.timed_out,
                                capture.cancelled || !cancel_pending,
                                capture.exit_code == 0
                                    && !capture.timed_out
                                    && !capture.cancelled
                                    && cancel_pending,
                            ),
                            Err(_) => (-1, false, !cancel_pending, false),
                        };
                        let status = if succeeded {
                            "succeeded"
                        } else if cancelled {
                            "cancelled"
                        } else if timed_out {
                            "timed_out"
                        } else {
                            "failed"
                        };
                        attempts_meta.push(ModelAttemptSummary {
                            model_id: candidate.model_id,
                            model: candidate.model,
                            provider: candidate.provider,
                            exit_code,
                            elapsed_ms,
                            timed_out,
                            cancelled,
                            status: status.to_owned(),
                        });
                        let mut push_failed_error: Option<String> = None;
                        if let (Some(ws_spec), Some(prepared)) =
                            (&workspace_spec, &prepared_workspace)
                        {
                            let outcome = finalize_workspace(
                                prepared,
                                ws_spec,
                                &runtime_root,
                                &git_bin,
                                succeeded,
                            )
                            .await;
                            if outcome.state == "push_failed" {
                                push_failed_error = Some(outcome.error.clone());
                            }
                            workspace_outcome = Some(outcome);
                            cleanup_workspace(&attempt_dir);
                        }
                        final_result = result;
                        if let Some(error) = push_failed_error {
                            final_result = Err(format!("workspace: {error}"));
                            break;
                        }
                        if succeeded || cancelled || timed_out {
                            break;
                        }
                    }
                }
            }
            let _ = tx.send(WorkerEvent::TaskDone {
                task_id: done_task,
                request_id: done_request,
                slot_id: done_slot,
                session_dir: final_session_dir.display().to_string(),
                result: final_result,
                attempts: attempts_meta,
                attempt: final_attempt,
                workspace: workspace_outcome,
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
        self.progress_pending.remove(task_id);
        self.progress_seq.remove(task_id);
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
            progress: None,
            workspace: None,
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

    fn finish_download_batch(
        &mut self,
        backend_id: &str,
        revision: u64,
        downloaded: Vec<DownloadedArtifact>,
        failure: Option<(DownloadErrorKind, String)>,
        now: i64,
    ) -> Vec<Frame> {
        let key = (backend_id.to_owned(), revision);
        let Some((kind, message)) = failure else {
            self.download_retries.remove(&key);
            eprintln!(
                "backend artifacts downloaded: {backend_id}:{revision} ({} files)",
                downloaded.len()
            );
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
        };
        let state = self.download_retries.entry(key.clone()).or_default();
        state.attempts = state.attempts.saturating_add(1);
        if kind == DownloadErrorKind::Integrity {
            state.integrity_failures = state.integrity_failures.saturating_add(1);
            if state.integrity_failures >= DOWNLOAD_INTEGRITY_RETRY_LIMIT {
                self.download_retries.remove(&key);
                let _ = self.backend.discard_staging(backend_id, revision);
                eprintln!(
                    "backend download rejected after {} integrity failures: {backend_id}:{revision}: {message}",
                    DOWNLOAD_INTEGRITY_RETRY_LIMIT
                );
                return vec![response(
                    FrameKind::BackendReject,
                    now,
                    &json!({
                        "backend_id": backend_id,
                        "revision": revision,
                        "reason": message
                    }),
                )];
            }
        }
        let attempts = state.attempts;
        let delay = download_retry_delay_ms(attempts);
        state.next_at_ms = Some(now.saturating_add(delay));
        eprintln!(
            "backend download retry scheduled in {delay} ms for {backend_id}:{revision} (attempt {attempts}): {message}"
        );
        Vec::new()
    }

    fn backend_accept_missing_frame(
        &self,
        backend_id: &str,
        revision: u64,
        now: i64,
    ) -> Option<Frame> {
        let manifest = self
            .backend
            .manifest_staged(revision, &self.scheduler_pub)
            .ok()?;
        if manifest.backend_id != backend_id {
            return None;
        }
        let missing: Vec<String> = manifest
            .artifacts
            .iter()
            .filter(|artifact| artifact.transport != "inline")
            .map(|artifact| format!("{}:{}", artifact.role, artifact.name))
            .collect();
        if missing.is_empty() {
            return None;
        }
        Some(response(
            FrameKind::BackendAccept,
            now,
            &json!({
                "backend_id": backend_id,
                "revision": revision,
                "missing": missing,
                "downloaded": []
            }),
        ))
    }

    fn download_retry_frames(&mut self, now: i64) -> Vec<Frame> {
        let due: Vec<(String, u64)> = self
            .download_retries
            .iter()
            .filter(|(key, state)| {
                state.next_at_ms.is_some_and(|at| at <= now)
                    && !self
                        .downloads
                        .get(*key)
                        .is_some_and(|tracker| tracker.pending > 0)
            })
            .map(|(key, _)| key.clone())
            .collect();
        let mut frames = Vec::new();
        for key in due {
            if let Some(state) = self.download_retries.get_mut(&key) {
                state.next_at_ms = None;
            }
            match self.backend_accept_missing_frame(&key.0, key.1, now) {
                Some(frame) => frames.push(frame),
                None => eprintln!(
                    "backend download retry skipped (no staged manifest): {}:{}",
                    key.0, key.1
                ),
            }
        }
        frames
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
                let outcome: Option<(
                    Vec<DownloadedArtifact>,
                    Option<(DownloadErrorKind, String)>,
                )> = match result {
                    Ok(bytes) => {
                        if let Some(tracker) = self.downloads.get_mut(&key) {
                            tracker.pending = tracker.pending.saturating_sub(1);
                            tracker.downloaded.push(DownloadedArtifact {
                                role,
                                name,
                                bytes,
                                ms: elapsed_ms,
                            });
                            if tracker.pending == 0 {
                                Some((tracker.downloaded.clone(), tracker.failure.take()))
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    }
                    Err((kind, message)) => {
                        eprintln!("download {role}:{name} failed: {message}");
                        if let Some(tracker) = self.downloads.get_mut(&key) {
                            tracker.pending = tracker.pending.saturating_sub(1);
                            let merged =
                                merge_download_failure(tracker.failure.take(), kind, message);
                            tracker.failure = Some(merged);
                            if tracker.pending == 0 {
                                tracker
                                    .failure
                                    .take()
                                    .map(|failure| (tracker.downloaded.clone(), Some(failure)))
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    }
                };
                if let Some((downloaded, failure)) = outcome {
                    self.downloads.remove(&key);
                    return self.finish_download_batch(
                        &backend_id,
                        revision,
                        downloaded,
                        failure,
                        now,
                    );
                }
                Vec::new()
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
            WorkerEvent::Progress {
                task_id,
                request_id,
                attempt,
                snapshot,
                captured_at,
            } => {
                let active = self
                    .tasks
                    .get(&task_id)
                    .is_some_and(|record| matches!(record.state.as_str(), "accepted" | "running"));
                if !active {
                    return Vec::new();
                }
                let snapshot = {
                    let mut secret_values: Vec<SecretString> = self.creds.all_values();
                    if let Ok(key) = read_api_key(&self.paths) {
                        secret_values.push(key);
                    }
                    let secret_refs: Vec<&SecretString> = secret_values.iter().collect();
                    let redact =
                        |text: String| self.creds.redact(&text, secret_refs.last().copied());
                    redact_json(&redact, snapshot)
                };
                let snapshot = crate::progress::enforce_snapshot_limit(
                    snapshot,
                    crate::progress::LIVE_SNAPSHOT_MAX_BYTES,
                );
                let seq = {
                    let entry = self.progress_seq.entry(task_id.clone()).or_insert(0);
                    *entry += 1;
                    *entry
                };
                let turn = snapshot.get("turn").cloned();
                self.progress_pending.insert(
                    task_id,
                    PendingProgress {
                        request_id,
                        attempt,
                        snapshot,
                        ts: captured_at,
                        seq,
                        turn,
                    },
                );
                Vec::new()
            }
            WorkerEvent::WorkspaceReady {
                task_id,
                request_id,
                workspace_id,
                base_commit,
                branch,
            } => {
                let active = self
                    .tasks
                    .get(&task_id)
                    .is_some_and(|record| matches!(record.state.as_str(), "accepted" | "running"));
                if !active {
                    return Vec::new();
                }
                vec![response(
                    FrameKind::WorkspaceReady,
                    now,
                    &json!({
                        "task_id": task_id,
                        "request_id": request_id,
                        "workspace_id": workspace_id,
                        "base_commit": base_commit,
                        "branch": branch,
                    }),
                )]
            }
            WorkerEvent::TaskDone {
                task_id,
                request_id,
                slot_id,
                session_dir,
                result,
                attempts,
                attempt: final_attempt,
                workspace,
            } => {
                let _ = self.cancels.remove(&task_id);
                let _ = self.pool.release(&slot_id, now);
                let cancelled = self.cancel_requested.remove(&task_id);
                self.progress_pending.remove(&task_id);
                if let Some(mut record) = self.tasks.get(&task_id).cloned() {
                    record.session_dir = Some(session_dir.clone());
                    if workspace.is_some() {
                        record.workspace = workspace.clone();
                    }
                    let _ = self.tasks.put(record);
                }
                let dir = Path::new(&session_dir);
                let artifacts = collect_artifacts(dir).unwrap_or_default();
                if cancelled {
                    self.progress_seq.remove(&task_id);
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
                let (terminal_line, exit_code, result_head, meta, elapsed_ms, timed_out) =
                    match result {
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
                            capture.timed_out,
                        ),
                        Err(error) => {
                            eprintln!("task {task_id} failed to run: {error}");
                            (None, -1, String::new(), None, 0, false)
                        }
                    };
                let redact = |text: String| self.creds.redact(&text, secret_refs.last().copied());
                let terminal_line = terminal_line.map(&redact);
                let result_head = redact(result_head);
                let meta =
                    attach_model_attempts(meta, &attempts).map(|value| redact_json(&redact, value));
                let final_status = if timed_out {
                    "timed_out"
                } else if exit_code == 0 {
                    "done"
                } else {
                    "error"
                };
                let final_seq = {
                    let entry = self.progress_seq.entry(task_id.clone()).or_insert(0);
                    *entry += 1;
                    *entry
                };
                let final_progress = {
                    let last_attempt = attempts.last();
                    let model = last_attempt.map(|item| item.model.as_str()).unwrap_or("");
                    let provider = last_attempt
                        .map(|item| item.provider.as_str())
                        .unwrap_or("");
                    let snapshot = crate::progress::build_final_snapshot(
                        dir,
                        &task_id,
                        final_attempt,
                        model,
                        provider,
                        final_status,
                        now,
                    );
                    let mut snapshot = redact_json(&redact, snapshot);
                    if let Some(obj) = snapshot.as_object_mut() {
                        obj.insert("seq".to_owned(), serde_json::json!(final_seq));
                    }
                    crate::progress::enforce_snapshot_limit(
                        snapshot,
                        crate::progress::FINAL_SNAPSHOT_MAX_BYTES,
                    )
                };
                self.progress_seq.remove(&task_id);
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
                    progress: Some(final_progress),
                    workspace,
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
            WorkerEvent::UpdateProgress {
                offer_id: _offer_id,
                artifact_id,
                bytes_downloaded,
            } => {
                if self.update_worker_artifact.as_deref() != Some(artifact_id.as_str())
                    || self.update_store.state.artifact_id != artifact_id
                    || self.update_store.state.state != "downloading"
                {
                    return Vec::new();
                }
                let _ = self.update_store.set_progress(bytes_downloaded);
                if self.update_connected {
                    vec![self.current_update_status_frame(now, "downloading", "")]
                } else {
                    Vec::new()
                }
            }
            WorkerEvent::UpdateFinished {
                offer_id,
                artifact_id,
                result,
            } => {
                let active = self.update_worker_artifact.as_deref() == Some(artifact_id.as_str())
                    && self.update_store.state.artifact_id == artifact_id
                    && !self.update_restarting_sent;
                if !active {
                    if self.update_store.state.artifact_id != artifact_id {
                        let _ =
                            std::fs::remove_file(update::package_path(&self.paths, &artifact_id));
                        let _ = std::fs::remove_file(update::part_path(&self.paths, &artifact_id));
                    }
                    return Vec::new();
                }
                self.update_worker_artifact = None;
                match result {
                    Ok(()) => {
                        let _ = self.update_store.mark_staged();
                        if self.update_draining {
                            return Vec::new();
                        }
                        if self.update_connected && self.update_offer.is_some() {
                            let mut frames = Vec::new();
                            if self.update_connected {
                                frames.push(self.current_update_status_frame(now, "staged", ""));
                            }
                            if let Ok(more) = self.begin_update_draining(now) {
                                frames.extend(more);
                            }
                            frames
                        } else if self.update_connected {
                            vec![self.current_update_status_frame(now, "staged", "")]
                        } else {
                            Vec::new()
                        }
                    }
                    Err(UpdateWorkerError::AuthExpired) => {
                        if let Some(offer) = self.update_offer.clone()
                            && offer.offer_id != offer_id
                            && offer.artifact_id == artifact_id
                        {
                            let progress = self.update_store.state.bytes_downloaded.min(offer.size);
                            let _ = self.update_store.accept_offer(&offer, progress);
                            self.update_retry_attempt = 0;
                            self.update_retry_at_ms = Some(now);
                            return Vec::new();
                        }
                        let _ = self.update_store.mark_auth_expired();
                        self.update_offer = None;
                        self.update_retry_at_ms = None;
                        if self.update_connected {
                            vec![self.current_update_status_frame(now, "failed", "auth_expired")]
                        } else {
                            Vec::new()
                        }
                    }
                    Err(UpdateWorkerError::Transient(message)) => {
                        eprintln!("update download retry scheduled: {message}");
                        self.update_retry_attempt = self.update_retry_attempt.saturating_add(1);
                        let shift = self.update_retry_attempt.min(5);
                        let delay_ms = (1000u64 << shift).min(30_000) as i64;
                        self.update_retry_at_ms = Some(now.saturating_add(delay_ms));
                        if self.update_connected {
                            vec![self.current_update_status_frame(now, "downloading", "")]
                        } else {
                            Vec::new()
                        }
                    }
                    Err(UpdateWorkerError::Permanent(reason)) => {
                        let _ = self.update_store.mark_permanent_failure(reason);
                        self.update_offer = None;
                        self.update_retry_at_ms = None;
                        if self.update_connected {
                            vec![self.current_update_status_frame(now, "failed", reason)]
                        } else {
                            Vec::new()
                        }
                    }
                }
            }
        }
    }
}

fn attach_model_attempts(meta: Option<Value>, attempts: &[ModelAttemptSummary]) -> Option<Value> {
    if attempts.is_empty() {
        return meta;
    }
    let attempts_value = serde_json::to_value(attempts).ok()?;
    match meta {
        Some(Value::Object(mut map)) => {
            map.insert("model_attempts".to_owned(), attempts_value);
            Some(Value::Object(map))
        }
        Some(other) => Some(json!({
            "result": other,
            "model_attempts": attempts_value
        })),
        None => Some(json!({"model_attempts": attempts_value})),
    }
}

fn valid_task_candidates(models: &[TaskModelCandidate]) -> bool {
    if models.len() > 20 {
        return false;
    }
    models.iter().all(|candidate| {
        let base_ok = (candidate.api_base.starts_with("https://")
            || candidate.api_base.starts_with("http://"))
            && !candidate
                .api_base
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_control());
        let provider_ok = matches!(
            candidate.provider.as_str(),
            "openai-responses" | "openai-chat" | "anthropic"
        );
        let env = candidate.api_key_env.as_bytes();
        let env_ok = !env.is_empty()
            && (env[0].is_ascii_alphabetic() || env[0] == b'_')
            && env
                .iter()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || *byte == b'_');
        base_ok
            && provider_ok
            && env_ok
            && !candidate.model.trim().is_empty()
            && candidate.model.len() <= 256
    })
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
        task_assign_domain_full, task_assign_domain_with_models,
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
        fixture_with_executor(None).await
    }

    async fn fixture_with_executor(
        executor: Option<Arc<dyn TaskExecutor>>,
    ) -> (tempfile::TempDir, Supervisor, String, String) {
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
        let mut sup = Supervisor::open_with_options(
            paths,
            NodeOptions {
                extra_root_der: None,
                executor,
                ..NodeOptions::default()
            },
        )
        .await
        .unwrap();
        sup.conn_id = "conn-1".into();
        sup.scheduler_pub = sched_pub;
        sup.task_pub = task_pub;
        sup.lease_expires_at = Some(now_ms() + 100_000);
        sup.update_connected = true;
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

    #[derive(Clone)]
    enum ScriptOutcome {
        Exit(i32),
        Err(String),
        Hang,
    }

    struct RecordedCall {
        env: String,
        api_base: Option<String>,
        session_dir: std::path::PathBuf,
        max_turns: Option<i64>,
    }

    struct ScriptExecutor {
        outcomes: Arc<std::sync::Mutex<std::collections::VecDeque<ScriptOutcome>>>,
        calls: Arc<std::sync::Mutex<Vec<RecordedCall>>>,
    }

    impl ScriptExecutor {
        fn new(
            outcomes: Vec<ScriptOutcome>,
        ) -> (Arc<Self>, Arc<std::sync::Mutex<Vec<RecordedCall>>>) {
            let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
            let executor = Arc::new(Self {
                outcomes: Arc::new(std::sync::Mutex::new(outcomes.into())),
                calls: calls.clone(),
            });
            (executor, calls)
        }
    }

    impl TaskExecutor for ScriptExecutor {
        fn run(
            &self,
            config: TaskDriverConfig,
            spec: TaskSpec,
            cancel: oneshot::Receiver<()>,
            on_started: Option<Box<dyn FnOnce() + Send>>,
        ) -> Pin<Box<dyn Future<Output = Result<RunCapture, String>> + Send + 'static>> {
            let env = spec
                .model_override
                .as_ref()
                .map(|m| m.api_key_env.clone())
                .unwrap_or_else(|| config.api_key_env.clone());
            let api_base = spec.model_override.as_ref().map(|m| m.api_base.clone());
            let session_dir = spec.session_dir.clone();
            let max_turns = spec.max_turns;
            self.calls.lock().unwrap().push(RecordedCall {
                env,
                api_base,
                session_dir,
                max_turns,
            });
            let outcome = self
                .outcomes
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(ScriptOutcome::Err("no scripted outcome".into()));
            Box::pin(async move {
                if let Some(callback) = on_started {
                    callback();
                }
                match outcome {
                    ScriptOutcome::Exit(code) => Ok(RunCapture {
                        exit_code: code,
                        terminal_line: Some(format!("exit-{code}")),
                        result_head: format!("result-{code}"),
                        meta: Some(json!({"candidate": true})),
                        elapsed_ms: 1,
                        cancelled: false,
                        timed_out: false,
                    }),
                    ScriptOutcome::Err(message) => Err(message),
                    ScriptOutcome::Hang => {
                        let _ = cancel.await;
                        Ok(RunCapture {
                            exit_code: -1,
                            terminal_line: None,
                            result_head: String::new(),
                            meta: None,
                            elapsed_ms: 1,
                            cancelled: true,
                            timed_out: false,
                        })
                    }
                }
            })
        }
    }

    fn two_model_candidates() -> Value {
        json!([
            {"model_id": 13, "provider_id": 2, "api_base": "https://a.example/v1", "model": "m1", "provider": "openai-responses", "api_key_env": "ENV_A"},
            {"model_id": 12, "provider_id": 3, "api_base": "https://b.example/v1", "model": "m2", "provider": "anthropic", "api_key_env": "ENV_B"}
        ])
    }

    fn assign_frame_with_max_turns(
        task_seed: &str,
        task_id: &str,
        request_id: &str,
        conn_id: &str,
        envelope: &str,
        max_turns: i64,
    ) -> Frame {
        let ts = now_ms();
        let domain = task_assign_domain_full(
            task_id,
            "gvx-test",
            1,
            conn_id,
            envelope,
            "gw-key",
            ts,
            30_000,
            request_id,
            None,
            Some(max_turns),
        )
        .unwrap();
        let sig = sign_bytes(task_seed, domain.as_bytes()).unwrap();
        let body = json!({
            "task_id": task_id, "request_id": request_id, "backend_id": "gvx-test",
            "revision": 1, "conn_id": conn_id, "envelope": envelope, "gateway_key": "gw-key",
            "deadline_ms": 30_000, "ts": ts, "sig": sig, "max_turns": max_turns
        });
        Frame::new(FrameKind::TaskAssign, fresh_mid(), ts, None, body)
    }

    fn assign_frame_with_models(
        task_seed: &str,
        task_id: &str,
        request_id: &str,
        conn_id: &str,
        envelope: &str,
        models: &Value,
    ) -> Frame {
        let ts = now_ms();
        let domain = task_assign_domain_with_models(
            task_id,
            "gvx-test",
            1,
            conn_id,
            envelope,
            "gw-key",
            ts,
            30_000,
            request_id,
            Some(models),
        )
        .unwrap();
        let sig = sign_bytes(task_seed, domain.as_bytes()).unwrap();
        let body = json!({
            "task_id": task_id, "request_id": request_id, "backend_id": "gvx-test",
            "revision": 1, "conn_id": conn_id, "envelope": envelope, "gateway_key": "gw-key",
            "deadline_ms": 30_000, "ts": ts, "sig": sig, "models": models
        });
        Frame::new(FrameKind::TaskAssign, fresh_mid(), ts, None, body)
    }

    async fn drain_terminal_frames(sup: &mut Supervisor) -> Vec<Frame> {
        loop {
            let event = tokio::time::timeout(Duration::from_secs(5), sup.worker_rx.recv())
                .await
                .expect("worker event timeout")
                .expect("worker channel closed");
            let frames = sup.handle_worker(event).await;
            if frames.iter().any(|frame| {
                matches!(
                    frame.frame_kind(),
                    Some(FrameKind::TaskFinished) | Some(FrameKind::TaskCancelled)
                )
            }) {
                return frames;
            }
        }
    }

    #[tokio::test]
    async fn assign_models_fall_back_in_order_and_record_non_secret_attempts() {
        let (executor, calls) =
            ScriptExecutor::new(vec![ScriptOutcome::Exit(2), ScriptOutcome::Exit(0)]);
        let (_dir, mut sup, _sched, task_seed) = fixture_with_executor(Some(executor)).await;
        let now = now_ms();
        sup.creds
            .install("ENV_A", SecretString::new("secret-a-value"), now + 100_000);
        sup.creds
            .install("ENV_B", SecretString::new("secret-b-value"), now + 100_000);
        let envelope = r#"{"v":1,"id":"t_multi","kind":"task"}"#;
        let models = two_model_candidates();
        let frame = assign_frame_with_models(
            &task_seed,
            "t_multi",
            "req-multi",
            "conn-1",
            envelope,
            &models,
        );
        let out = sup.handle_frame(frame, now).await.unwrap();
        assert_eq!(out[0].frame_kind(), Some(FrameKind::TaskAccepted));

        let frames = drain_terminal_frames(&mut sup).await;
        let finished = frames
            .iter()
            .find(|frame| frame.frame_kind() == Some(FrameKind::TaskFinished))
            .expect("task.finished");
        assert_eq!(finished.body["exit_code"], 0);
        assert_eq!(finished.body["terminal_line"], "exit-0");
        let attempts = finished.body["meta"]["model_attempts"].as_array().unwrap();
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[0]["model_id"], 13);
        assert_eq!(attempts[0]["status"], "failed");
        assert_eq!(attempts[0]["exit_code"], 2);
        assert_eq!(attempts[1]["model_id"], 12);
        assert_eq!(attempts[1]["status"], "succeeded");
        assert_eq!(attempts[1]["exit_code"], 0);
        assert_eq!(finished.body["meta"]["candidate"], true);
        let text = finished.body.to_string();
        assert!(!text.contains("secret-a-value"));
        assert!(!text.contains("secret-b-value"));

        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].env, "ENV_A");
        assert_eq!(calls[0].api_base.as_deref(), Some("https://a.example/v1"));
        assert_eq!(calls[0].max_turns, Some(200));
        assert_eq!(calls[1].env, "ENV_B");
        assert_eq!(calls[1].api_base.as_deref(), Some("https://b.example/v1"));
        assert_ne!(calls[0].session_dir, calls[1].session_dir);
        assert_eq!(
            sup.tasks.get("t_multi").unwrap().session_dir.as_deref(),
            Some(calls[1].session_dir.to_string_lossy().as_ref())
        );
        drop(calls);
        assert!(sup.pool.capacity("gvx-test", 1).unwrap().free == 1);
    }

    #[tokio::test]
    async fn assign_models_all_failed_returns_last_failure() {
        let (executor, calls) = ScriptExecutor::new(vec![
            ScriptOutcome::Exit(3),
            ScriptOutcome::Err("boom".into()),
        ]);
        let (_dir, mut sup, _sched, task_seed) = fixture_with_executor(Some(executor)).await;
        let now = now_ms();
        sup.creds
            .install("ENV_A", SecretString::new("secret-a-value"), now + 100_000);
        sup.creds
            .install("ENV_B", SecretString::new("secret-b-value"), now + 100_000);
        let envelope = r#"{"v":1,"id":"t_fail","kind":"task"}"#;
        let frame = assign_frame_with_models(
            &task_seed,
            "t_fail",
            "req-fail",
            "conn-1",
            envelope,
            &two_model_candidates(),
        );
        sup.handle_frame(frame, now).await.unwrap();
        let frames = drain_terminal_frames(&mut sup).await;
        let finished = frames
            .iter()
            .find(|frame| frame.frame_kind() == Some(FrameKind::TaskFinished))
            .unwrap();
        assert_eq!(finished.body["exit_code"], -1);
        let attempts = finished.body["meta"]["model_attempts"].as_array().unwrap();
        assert_eq!(attempts.len(), 2);
        assert!(attempts.iter().all(|a| a["status"] == "failed"));
        assert_eq!(calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn assign_models_skip_missing_credentials_and_require_one_runnable() {
        let (executor, calls) = ScriptExecutor::new(vec![ScriptOutcome::Exit(0)]);
        let (_dir, mut sup, _sched, task_seed) = fixture_with_executor(Some(executor)).await;
        let now = now_ms();
        sup.creds
            .install("ENV_B", SecretString::new("secret-b-value"), now + 100_000);
        let envelope = r#"{"v":1,"id":"t_skip","kind":"task"}"#;
        let frame = assign_frame_with_models(
            &task_seed,
            "t_skip",
            "req-skip",
            "conn-1",
            envelope,
            &two_model_candidates(),
        );
        sup.handle_frame(frame, now).await.unwrap();
        let frames = drain_terminal_frames(&mut sup).await;
        let finished = frames
            .iter()
            .find(|frame| frame.frame_kind() == Some(FrameKind::TaskFinished))
            .unwrap();
        let attempts = finished.body["meta"]["model_attempts"].as_array().unwrap();
        assert_eq!(attempts[0]["status"], "skipped_credential");
        assert_eq!(attempts[1]["status"], "succeeded");
        assert_eq!(calls.lock().unwrap().len(), 1);
        sup.creds.clear();

        let envelope = r#"{"v":1,"id":"t_none","kind":"task"}"#;
        let frame = assign_frame_with_models(
            &task_seed,
            "t_none",
            "req-none",
            "conn-1",
            envelope,
            &two_model_candidates(),
        );
        let out = sup.handle_frame(frame, now_ms()).await.unwrap();
        assert_eq!(out[0].frame_kind(), Some(FrameKind::TaskAccepted));
        assert_eq!(out[1].frame_kind(), Some(FrameKind::TaskFinished));
        assert_eq!(out[1].body["exit_code"], -1);
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn assign_models_cancel_stops_fallback_attempts() {
        let (executor, calls) =
            ScriptExecutor::new(vec![ScriptOutcome::Hang, ScriptOutcome::Exit(0)]);
        let (_dir, mut sup, sched_seed, task_seed) = fixture_with_executor(Some(executor)).await;
        let now = now_ms();
        sup.creds
            .install("ENV_A", SecretString::new("secret-a-value"), now + 100_000);
        sup.creds
            .install("ENV_B", SecretString::new("secret-b-value"), now + 100_000);
        let envelope = r#"{"v":1,"id":"t_cancel","kind":"task"}"#;
        let frame = assign_frame_with_models(
            &task_seed,
            "t_cancel",
            "req-cancel",
            "conn-1",
            envelope,
            &two_model_candidates(),
        );
        sup.handle_frame(frame, now).await.unwrap();
        let started = tokio::time::timeout(Duration::from_secs(5), sup.worker_rx.recv())
            .await
            .expect("task started timeout")
            .unwrap();
        let started_frames = sup.handle_worker(started).await;
        assert!(
            started_frames
                .iter()
                .any(|f| f.frame_kind() == Some(FrameKind::TaskStarted))
        );
        let cancel = signed_control(
            &sched_seed,
            "task.cancel",
            json!({"task_id": "t_cancel", "request_id": "req-cancel", "reason": "test"}),
        );
        sup.handle_frame(cancel, now_ms()).await.unwrap();
        let frames = drain_terminal_frames(&mut sup).await;
        assert!(
            frames
                .iter()
                .any(|f| f.frame_kind() == Some(FrameKind::TaskCancelled))
        );
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn assign_rejects_unsupported_model_candidates_before_reserving_slot() {
        let (_dir, mut sup, _sched, task_seed) = fixture().await;
        let envelope = r#"{"v":1,"id":"t_bad","kind":"task"}"#;
        let bad_models = json!([
            {"model_id": 9, "provider_id": 4, "api_base": "https://g.example/v1", "model": "gemini", "provider": "google-gemini", "api_key_env": "K_G"}
        ]);
        let frame = assign_frame_with_models(
            &task_seed,
            "t_bad",
            "req-bad-models",
            "conn-1",
            envelope,
            &bad_models,
        );
        let out = sup.handle_frame(frame, now_ms()).await.unwrap();
        assert_eq!(out[0].frame_kind(), Some(FrameKind::TaskReject));
        assert_eq!(out[0].body["reason"], "invalid_task_models");
        assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().busy, 0);
        assert!(sup.tasks.get("t_bad").is_none());
    }

    #[tokio::test]
    async fn assign_rejects_invalid_max_turns_before_slot_or_record_mutation() {
        let (_dir, mut sup, _sched, task_seed) = fixture().await;
        let envelope = r#"{"v":1,"id":"t_bad_turns","kind":"task"}"#;
        for (i, invalid) in [0i64, -1, 1_000_001].into_iter().enumerate() {
            let request_id = format!("req-bad-turns-{i}");
            let frame = assign_frame_with_max_turns(
                &task_seed,
                "t_bad_turns",
                &request_id,
                "conn-1",
                envelope,
                invalid,
            );
            let out = sup.handle_frame(frame, now_ms()).await.unwrap();
            assert_eq!(out[0].frame_kind(), Some(FrameKind::TaskReject));
            assert_eq!(out[0].body["reason"], "invalid_max_turns");
            assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().busy, 0);
            assert!(sup.tasks.get("t_bad_turns").is_none());
            assert!(!sup.fences.is_fenced(&request_id, now_ms()));
        }
    }

    #[tokio::test]
    async fn assign_defaults_max_turns_to_200_and_propagates_explicit_value() {
        let (executor, calls) =
            ScriptExecutor::new(vec![ScriptOutcome::Exit(0), ScriptOutcome::Exit(0)]);
        let (_dir, mut sup, _sched, task_seed) = fixture_with_executor(Some(executor)).await;
        let now = now_ms();
        sup.creds.install(
            "MODEL_KEY",
            SecretString::new("secret-default-value"),
            now + 100_000,
        );
        let envelope = r#"{"v":1,"id":"t_turns_default","kind":"task"}"#;
        let frame = assign_frame(
            &task_seed,
            "t_turns_default",
            "req-turns-default",
            "conn-1",
            envelope,
        );
        let out = sup.handle_frame(frame, now).await.unwrap();
        assert_eq!(out[0].frame_kind(), Some(FrameKind::TaskAccepted));
        let frames = drain_terminal_frames(&mut sup).await;
        assert!(
            frames
                .iter()
                .any(|f| f.frame_kind() == Some(FrameKind::TaskFinished))
        );
        {
            let calls = calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].max_turns, Some(200));
        }

        let envelope = r#"{"v":1,"id":"t_turns_explicit","kind":"task"}"#;
        let frame = assign_frame_with_max_turns(
            &task_seed,
            "t_turns_explicit",
            "req-turns-explicit",
            "conn-1",
            envelope,
            7,
        );
        let out = sup.handle_frame(frame, now).await.unwrap();
        assert_eq!(out[0].frame_kind(), Some(FrameKind::TaskAccepted));
        let frames = drain_terminal_frames(&mut sup).await;
        assert!(
            frames
                .iter()
                .any(|f| f.frame_kind() == Some(FrameKind::TaskFinished))
        );
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1].max_turns, Some(7));
    }

    #[tokio::test]
    async fn high_water_scale_up_requires_sustain_resets_window_and_respects_cap() {
        let (_dir, mut sup, _sched, _task_seed) = fixture_with_executor(None).await;
        sup.policy = ScalePolicy {
            max_slots: 3,
            high_water_percent: 70,
            sustain_ms: 10,
            idle_timeout_ms: 60_000,
        };
        let t0 = 1_000;
        let s1 = sup.pool.reserve("gvx-test", 1, "task-1", t0).unwrap();
        assert_eq!(s1.as_deref(), Some("slot-1"));
        assert_eq!(sup.maybe_scale_active(t0), None);
        assert_eq!(sup.maybe_scale_active(t0 + 5), None);
        assert_eq!(sup.maybe_scale_active(t0 + 11).as_deref(), Some("slot-2"));
        let cap = sup.pool.capacity("gvx-test", 1).unwrap();
        assert_eq!((cap.total, cap.busy, cap.free), (2, 1, 1));

        let s2 = sup.pool.reserve("gvx-test", 1, "task-2", t0 + 11).unwrap();
        assert_eq!(s2.as_deref(), Some("slot-2"));
        assert_eq!(sup.maybe_scale_active(t0 + 12), None);
        assert_eq!(sup.maybe_scale_active(t0 + 20), None);
        assert_eq!(sup.maybe_scale_active(t0 + 22).as_deref(), Some("slot-3"));
        let s3 = sup.pool.reserve("gvx-test", 1, "task-3", t0 + 22).unwrap();
        assert_eq!(s3.as_deref(), Some("slot-3"));
        assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().total, 3);
        assert_eq!(sup.maybe_scale_active(t0 + 40), None);

        for slot in [s1, s2, s3] {
            if let Some(id) = slot {
                sup.pool.release(&id, t0 + 50).unwrap();
            }
        }
        assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().busy, 0);
        assert_eq!(sup.maybe_scale_active(t0 + 51), None);
        assert!(sup.scale_high_key.is_none());
        assert!(sup.scale_high_since_ms.is_none());

        sup.policy.max_slots = 4;
        for (i, task) in ["task-4", "task-5", "task-6"].iter().enumerate() {
            let slot = sup
                .pool
                .reserve("gvx-test", 1, task, 2_000 + i as i64)
                .unwrap();
            assert!(slot.is_some());
        }
        assert_eq!(sup.maybe_scale_active(2_000), None);
        sup.scale_high_key = Some(("stale-backend".to_owned(), 9));
        assert_eq!(sup.maybe_scale_active(2_010), None);
        assert_eq!(sup.scale_high_key, Some(("gvx-test".to_owned(), 1)));
        assert_eq!(sup.scale_high_since_ms, Some(2_010));
        assert_eq!(sup.maybe_scale_active(2_021).as_deref(), Some("slot-4"));
    }

    #[tokio::test]
    async fn signed_scale_command_applies_target_and_max_and_emits_capacity() {
        let (_dir, mut sup, sched_seed, _task_seed) = fixture().await;
        let now = now_ms();
        let cmd = signed_control(
            &sched_seed,
            "scale.command",
            json!({
                "command_id": "sc_0123456789abcdef01234567",
                "backend_id": "gvx-test",
                "revision": 1,
                "target_slots": 3,
                "max_slots": 6,
                "reason": "auto:load_low"
            }),
        );
        let out = sup.handle_frame(cmd.clone(), now).await.unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].frame_kind(), Some(FrameKind::ScaleAck));
        assert_eq!(out[0].body["status"], "applied");
        assert_eq!(out[0].body["target_slots"], 3);
        assert_eq!(out[0].body["max_slots"], 6);
        assert!(out[0].body.get("reason").is_none());
        assert_eq!(out[1].frame_kind(), Some(FrameKind::CapacityUpdate));
        assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().total, 3);
        assert_eq!(sup.policy.max_slots, 6);
        assert_eq!(sup.scheduler_target_slots, Some(3));

        let replay = sup.handle_frame(cmd, now).await.unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].resent, Some(true));
        assert_eq!(replay[0].body["status"], "applied");
        assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().total, 3);

        // Local shrink honours the scheduler floor instead of 1.
        let removed = sup
            .pool
            .shrink_idle(
                "gvx-test",
                1,
                100_000,
                1,
                sup.scheduler_target_slots.unwrap_or(1).max(1) as usize,
            )
            .unwrap();
        assert!(removed.is_empty());
        assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().total, 3);
    }

    #[tokio::test]
    async fn scale_command_rejects_bad_bounds_mismatch_and_unsigned_without_changes() {
        let (_dir, mut sup, sched_seed, _task_seed) = fixture().await;
        let now = now_ms();
        let base = |target: u64, max: u64| {
            json!({
                "command_id": "sc_0123456789abcdef01234567",
                "backend_id": "gvx-test",
                "revision": 1,
                "target_slots": target,
                "max_slots": max,
                "reason": "test"
            })
        };
        for (target, max) in [(0u64, 6u64), (7, 6), (1, 65), (2, 1)] {
            let cmd = signed_control(&sched_seed, "scale.command", base(target, max));
            let out = sup.handle_frame(cmd, now).await.unwrap();
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].body["status"], "rejected");
            assert_eq!(out[0].body["reason"], "scale_limit_exceeded");
        }
        let mut fields = base(2, 4);
        fields["revision"] = json!(2);
        let out = sup
            .handle_frame(signed_control(&sched_seed, "scale.command", fields), now)
            .await
            .unwrap();
        assert_eq!(out[0].body["reason"], "revision_mismatch");

        let mut fields = base(2, 4);
        fields["backend_id"] = json!("other");
        let out = sup
            .handle_frame(signed_control(&sched_seed, "scale.command", fields), now)
            .await
            .unwrap();
        assert_eq!(out[0].body["reason"], "revision_mismatch");

        let mut fields = base(2, 4);
        fields["command_id"] = json!("bad id!");
        let out = sup
            .handle_frame(signed_control(&sched_seed, "scale.command", fields), now)
            .await
            .unwrap();
        assert_eq!(out[0].body["reason"], "invalid_scale_command");

        let wrong_key = signed_control(&"00".repeat(32), "scale.command", base(2, 4));
        let error = sup.handle_frame(wrong_key, now).await.unwrap_err();
        assert_eq!(error, "protocol: unauthorized");

        let mut unsigned = base(2, 4);
        unsigned["sig"] = json!("00");
        let frame = Frame::new(FrameKind::ScaleCommand, fresh_mid(), now, None, unsigned);
        let error = sup.handle_frame(frame, now).await.unwrap_err();
        assert_eq!(error, "protocol: unauthorized");

        assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().total, 1);
        assert_eq!(sup.policy.max_slots, 6);
        assert_eq!(sup.scheduler_target_slots, None);
    }

    #[tokio::test]
    async fn lowering_scale_target_drains_busy_slots_without_killing_tasks() {
        let (_dir, mut sup, sched_seed, _task_seed) = fixture().await;
        let now = now_ms();
        let up = signed_control(
            &sched_seed,
            "scale.command",
            json!({
                "command_id": "sc_aaaaaaaaaaaaaaaaaaaaaaaa",
                "backend_id": "gvx-test", "revision": 1,
                "target_slots": 3, "max_slots": 6, "reason": "test"
            }),
        );
        sup.handle_frame(up, now).await.unwrap();
        assert_eq!(
            sup.pool
                .reserve("gvx-test", 1, "task-1", 20)
                .unwrap()
                .as_deref(),
            Some("slot-1")
        );
        assert_eq!(
            sup.pool
                .reserve("gvx-test", 1, "task-2", 21)
                .unwrap()
                .as_deref(),
            Some("slot-2")
        );
        let down = signed_control(
            &sched_seed,
            "scale.command",
            json!({
                "command_id": "sc_bbbbbbbbbbbbbbbbbbbbbbbb",
                "backend_id": "gvx-test", "revision": 1,
                "target_slots": 1, "max_slots": 4, "reason": "admin"
            }),
        );
        let out = sup.handle_frame(down, now + 1).await.unwrap();
        assert_eq!(out[0].body["status"], "applied");
        let cap = sup.pool.capacity("gvx-test", 1).unwrap();
        assert_eq!((cap.total, cap.busy, cap.free), (1, 1, 0));
        let draining: Vec<(String, Option<String>)> = sup
            .pool
            .slots()
            .iter()
            .filter(|slot| slot.state == "draining")
            .map(|slot| (slot.slot_id.clone(), slot.task_id.clone()))
            .collect();
        assert_eq!(draining.len(), 1);
        assert_eq!(draining[0].1.as_deref(), Some("task-1"));
        sup.pool.release(&draining[0].0, 30).unwrap();
        assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().total, 1);
        assert_eq!(sup.scheduler_target_slots, Some(1));
        assert_eq!(sup.policy.max_slots, 4);
    }

    #[tokio::test]
    async fn local_scale_guard_freezes_at_80_and_thaws_below_50_with_cpu_cap() {
        let (_dir, mut sup, _sched, _task_seed) = fixture().await;
        assert!(!next_memory_frozen(false, 79));
        assert!(next_memory_frozen(false, 80));
        assert!(next_memory_frozen(true, 60));
        assert!(next_memory_frozen(true, 50));
        assert!(!next_memory_frozen(true, 49));

        sup.policy = ScalePolicy {
            max_slots: 3,
            high_water_percent: 70,
            sustain_ms: 10,
            idle_timeout_ms: 60_000,
        };
        let t0 = 1_000;
        let s1 = sup.pool.reserve("gvx-test", 1, "task-1", t0).unwrap();
        assert_eq!(s1.as_deref(), Some("slot-1"));
        let reading = |cpu: u64, memory: u64| LoadReading {
            cpu_percent: cpu,
            memory_percent: memory,
            memory_used_bytes: memory,
            memory_total_bytes: 100,
            sampled_at_ms: t0,
        };
        sup.last_load = Some(reading(10, 85));
        sup.local_memory_frozen = next_memory_frozen(sup.local_memory_frozen, 85);
        assert!(sup.local_memory_frozen);
        assert_eq!(sup.maybe_scale_active(t0), None);
        assert_eq!(sup.maybe_scale_active(t0 + 5), None);
        assert_eq!(sup.maybe_scale_active(t0 + 11), None);

        sup.last_load = Some(reading(10, 60));
        sup.local_memory_frozen = next_memory_frozen(sup.local_memory_frozen, 60);
        assert!(sup.local_memory_frozen);
        assert_eq!(sup.maybe_scale_active(t0 + 20), None);

        sup.last_load = Some(reading(90, 49));
        sup.local_memory_frozen = next_memory_frozen(sup.local_memory_frozen, 49);
        assert!(!sup.local_memory_frozen);
        assert_eq!(sup.maybe_scale_active(t0 + 30), None);

        sup.last_load = Some(reading(50, 49));
        assert_eq!(sup.maybe_scale_active(t0 + 40), None);
        assert_eq!(sup.maybe_scale_active(t0 + 51).as_deref(), Some("slot-2"));
        assert_eq!(sup.pool.capacity("gvx-test", 1).unwrap().total, 2);
    }

    #[tokio::test]
    async fn load_update_frame_reports_integers_every_interval() {
        let (_dir, sup, _sched, _task_seed) = fixture().await;
        let reading = LoadReading {
            cpu_percent: 35,
            memory_percent: 62,
            memory_used_bytes: 1063,
            memory_total_bytes: 1718,
            sampled_at_ms: 1_000,
        };
        let t0 = sup.last_load_report_ms;
        assert!(sup.load_update_frame(&reading, t0 + 4_999).is_none());
        let frame = sup.load_update_frame(&reading, t0 + 5_000).unwrap();
        assert_eq!(frame.frame_kind(), Some(FrameKind::LoadUpdate));
        assert_eq!(frame.ack, None);
        assert_eq!(frame.resent, None);
        assert_eq!(frame.body["node_id"], sup.node_id);
        assert_eq!(frame.body["cpu_percent"], 35);
        assert_eq!(frame.body["memory_percent"], 62);
        assert_eq!(frame.body["memory_used_bytes"], 1063);
        assert_eq!(frame.body["memory_total_bytes"], 1718);
        assert_eq!(frame.body["ts"], t0 + 5_000);
        assert_eq!(frame.body.as_object().unwrap().len(), 6);

        let wild = LoadReading {
            cpu_percent: 200,
            memory_percent: 150,
            memory_used_bytes: 2000,
            memory_total_bytes: 1000,
            sampled_at_ms: 2_000,
        };
        let frame = sup.load_update_frame(&wild, t0 + 5_001).unwrap();
        assert_eq!(frame.body["cpu_percent"], 100);
        assert_eq!(frame.body["memory_percent"], 100);
        assert_eq!(frame.body["memory_used_bytes"], 1000);
    }

    fn single_model_candidate() -> Value {
        json!([{
            "model_id": 13, "provider_id": 2, "api_base": "https://a.example/v1",
            "model": "m1", "provider": "openai-responses", "api_key_env": "ENV_A"
        }])
    }

    #[tokio::test]
    async fn progress_events_are_batched_redacted_and_cleaned_on_cancel() {
        let (executor, _calls) = ScriptExecutor::new(vec![ScriptOutcome::Hang]);
        let (_dir, mut sup, sched_seed, task_seed) = fixture_with_executor(Some(executor)).await;
        let now = now_ms();
        sup.creds.install(
            "ENV_A",
            SecretString::new("secret-progress-value"),
            now + 100_000,
        );
        let envelope = r#"{"v":1,"id":"t_prog","kind":"task"}"#;
        let frame = assign_frame_with_models(
            &task_seed,
            "t_prog",
            "req-prog",
            "conn-1",
            envelope,
            &single_model_candidate(),
        );
        let out = sup.handle_frame(frame, now).await.unwrap();
        assert_eq!(out[0].frame_kind(), Some(FrameKind::TaskAccepted));
        let started = tokio::time::timeout(Duration::from_secs(5), sup.worker_rx.recv())
            .await
            .expect("task started timeout")
            .expect("worker closed");
        let started_frames = sup.handle_worker(started).await;
        assert!(
            started_frames
                .iter()
                .any(|frame| frame.frame_kind() == Some(FrameKind::TaskStarted))
        );

        let first = sup
            .handle_worker(WorkerEvent::Progress {
                task_id: "t_prog".into(),
                request_id: "req-prog".into(),
                attempt: 0,
                snapshot: json!({
                    "v": 1, "kind": "snapshot", "status": "running", "task_id": "t_prog",
                    "events": [{"kind": "tool_result", "output": "leaked secret-progress-value"}],
                    "harness_log": ["secret-progress-value in log"]
                }),
                captured_at: 1_000,
            })
            .await;
        assert!(first.is_empty());
        assert_eq!(sup.progress_seq.get("t_prog"), Some(&1));
        let frames = sup.take_progress_frames(now + 5_000);
        assert_eq!(frames.len(), 1);
        let frame = &frames[0];
        assert_eq!(frame.frame_kind(), Some(FrameKind::TaskProgress));
        assert_eq!(frame.body["items"][0]["task_id"], "t_prog");
        assert_eq!(frame.body["items"][0]["request_id"], "req-prog");
        assert_eq!(frame.body["items"][0]["seq"], 1);
        assert_eq!(frame.body["items"][0]["kind"], "snapshot");
        let text = frame.body.to_string();
        assert!(text.contains("<redacted>"));
        assert!(!text.contains("secret-progress-value"));
        assert!(!text.contains("progress_url"));

        // A second update replaces the pending snapshot and increments seq.
        sup.handle_worker(WorkerEvent::Progress {
            task_id: "t_prog".into(),
            request_id: "req-prog".into(),
            attempt: 0,
            snapshot: json!({"v": 1, "kind": "snapshot", "status": "running", "task_id": "t_prog", "turn": 4}),
            captured_at: 2_000,
        })
        .await;
        let frames = sup.take_progress_frames(now + 10_000);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].body["items"][0]["seq"], 2);
        assert_eq!(frames[0].body["items"][0]["turn"], 4);
        assert_eq!(frames[0].body["items"].as_array().unwrap().len(), 1);
        assert!(sup.progress_pending.is_empty());

        let cancel = signed_control(
            &sched_seed,
            "task.cancel",
            json!({"task_id": "t_prog", "request_id": "req-prog", "reason": "test"}),
        );
        sup.handle_frame(cancel, now_ms()).await.unwrap();
        let frames = drain_terminal_frames(&mut sup).await;
        assert!(
            frames
                .iter()
                .any(|frame| frame.frame_kind() == Some(FrameKind::TaskCancelled))
        );
        assert!(sup.progress_pending.is_empty());
        assert!(!sup.progress_seq.contains_key("t_prog"));
    }

    #[tokio::test]
    async fn task_finished_carries_final_progress_without_progress_url() {
        let (executor, _calls) = ScriptExecutor::new(vec![ScriptOutcome::Exit(0)]);
        let (_dir, mut sup, _sched, task_seed) = fixture_with_executor(Some(executor)).await;
        let now = now_ms();
        sup.creds.install(
            "ENV_A",
            SecretString::new("secret-final-value"),
            now + 100_000,
        );
        let envelope = r#"{"v":1,"id":"t_final","kind":"task"}"#;
        let frame = assign_frame_with_models(
            &task_seed,
            "t_final",
            "req-final",
            "conn-1",
            envelope,
            &single_model_candidate(),
        );
        let out = sup.handle_frame(frame, now).await.unwrap();
        assert_eq!(out[0].frame_kind(), Some(FrameKind::TaskAccepted));
        let frames = drain_terminal_frames(&mut sup).await;
        let finished = frames
            .iter()
            .find(|frame| frame.frame_kind() == Some(FrameKind::TaskFinished))
            .expect("task.finished");
        assert_eq!(finished.body["progress"]["kind"], "final");
        assert_eq!(finished.body["progress"]["status"], "done");
        assert_eq!(finished.body["progress"]["task_id"], "t_final");
        assert_eq!(finished.body["progress"]["attempt"], 0);
        let text = finished.body.to_string();
        assert!(!text.contains("progress_url"));
        assert!(!text.contains("secret-final-value"));
        assert!(!sup.progress_pending.contains_key("t_final"));
        assert!(!sup.progress_seq.contains_key("t_final"));
    }

    #[tokio::test]
    async fn progress_is_ignored_after_terminal_state_and_for_unknown_task() {
        let (_dir, mut sup, _sched, _task_seed) = fixture().await;
        let frames = sup
            .handle_worker(WorkerEvent::Progress {
                task_id: "t_missing".into(),
                request_id: "req".into(),
                attempt: 0,
                snapshot: json!({"v": 1}),
                captured_at: 1,
            })
            .await;
        assert!(frames.is_empty());
        assert!(sup.progress_pending.is_empty());
        assert!(!sup.progress_seq.contains_key("t_missing"));
        assert!(sup.take_progress_frames(now_ms() + 10_000).is_empty());
    }

    fn signed_update_frame(sched_seed: &str, kind: &str, unsigned: Value) -> Frame {
        let ts = now_ms();
        let mid = fresh_mid();
        let domain = control_signing_domain(kind, &mid, ts, &unsigned).unwrap();
        let sig = sign_bytes(sched_seed, domain.as_bytes()).unwrap();
        let mut body = unsigned;
        body["sig"] = json!(sig);
        let frame_kind = match kind {
            "update.offer" => FrameKind::UpdateOffer,
            "update.withdraw" => FrameKind::UpdateWithdraw,
            _ => FrameKind::UpdateStatus,
        };
        Frame::new(frame_kind, mid, ts, None, body)
    }

    fn sample_update_offer(
        offer_id: &str,
        version: &str,
        target: &str,
        artifact_id: &str,
        expires_at: i64,
    ) -> Value {
        json!({
            "offer_id": offer_id,
            "version": version,
            "target": target,
            "artifact_id": artifact_id,
            "url": format!("https://example.test/api/v1/communicator-artifacts/{artifact_id}"),
            "token": "secret-offer-download-token",
            "digest": format!("sha256:{}", "c".repeat(64)),
            "size": 3,
            "expires_at": expires_at
        })
    }

    fn install_ok_preparer(sup: &mut Supervisor, artifact_id: &str) {
        let staged = update::package_path(&sup.paths, artifact_id);
        sup.update_preparer = Some(Arc::new(move |_offer| {
            if let Some(parent) = staged.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::write(&staged, b"new").unwrap();
            Ok(())
        }));
    }

    async fn next_update_event(sup: &mut Supervisor) -> WorkerEvent {
        tokio::time::timeout(Duration::from_secs(5), sup.worker_rx.recv())
            .await
            .expect("update worker timeout")
            .expect("worker channel closed")
    }

    #[tokio::test]
    async fn update_offer_validation_rejects_tamper_expiry_target_and_non_higher() {
        let (_dir, mut sup, sched_seed, _task_seed) = fixture().await;
        let now = now_ms();
        let own = fh_protocol::version::build_target();
        let other = if own == "windows-x86_64" {
            "linux-x86_64"
        } else {
            "windows-x86_64"
        };
        install_ok_preparer(&mut sup, "art_0123456789abcdef01234567");

        let valid = signed_update_frame(
            &sched_seed,
            "update.offer",
            sample_update_offer(
                "up_0123456789abcdef01234567",
                "0.3.0",
                own,
                "art_0123456789abcdef01234567",
                now + 60_000,
            ),
        );
        let mut tampered = valid.clone();
        tampered.body["token"] = json!("evil-token");
        assert!(sup.handle_update_offer(&tampered, now).is_err());
        assert_eq!(sup.update_store.state.state, "idle");

        let expired = signed_update_frame(
            &sched_seed,
            "update.offer",
            sample_update_offer(
                "up_0123456789abcdef01234567",
                "0.3.0",
                own,
                "art_0123456789abcdef01234567",
                now - 1,
            ),
        );
        assert!(sup.handle_update_offer(&expired, now).unwrap().is_empty());
        let wrong_target = signed_update_frame(
            &sched_seed,
            "update.offer",
            sample_update_offer(
                "up_0123456789abcdef01234567",
                "0.3.0",
                other,
                "art_0123456789abcdef01234567",
                now + 60_000,
            ),
        );
        assert!(
            sup.handle_update_offer(&wrong_target, now)
                .unwrap()
                .is_empty()
        );
        let not_higher = signed_update_frame(
            &sched_seed,
            "update.offer",
            sample_update_offer(
                "up_0123456789abcdef01234567",
                env!("CARGO_PKG_VERSION"),
                own,
                "art_0123456789abcdef01234567",
                now + 60_000,
            ),
        );
        assert!(
            sup.handle_update_offer(&not_higher, now)
                .unwrap()
                .is_empty()
        );
        assert_eq!(sup.update_store.state.state, "idle");
        assert!(sup.update_offer.is_none());
    }

    #[tokio::test]
    async fn update_drain_rejects_assignments_waits_for_tasks_and_commits_restart() {
        let (_dir, mut sup, sched_seed, task_seed) = fixture().await;
        let now = now_ms();
        let aid = "art_0123456789abcdef01234567";
        install_ok_preparer(&mut sup, aid);
        let offer = signed_update_frame(
            &sched_seed,
            "update.offer",
            sample_update_offer(
                "up_0123456789abcdef01234567",
                "0.3.0",
                fh_protocol::version::build_target(),
                aid,
                now + 60_000,
            ),
        );
        let accepted = sup.handle_update_offer(&offer, now).unwrap();
        assert_eq!(accepted[0].frame_kind(), Some(FrameKind::UpdateStatus));
        assert_eq!(accepted[0].body["state"], "downloading");
        assert_eq!(accepted[0].body["offer_id"], "up_0123456789abcdef01234567");
        let event = next_update_event(&mut sup).await;
        let frames = sup.handle_worker(event).await;
        let states: Vec<&str> = frames
            .iter()
            .filter(|f| f.frame_kind() == Some(FrameKind::UpdateStatus))
            .map(|f| f.body["state"].as_str().unwrap())
            .collect();
        assert_eq!(states, vec!["staged", "draining"]);
        assert!(sup.update_draining);
        assert_eq!(sup.update_store.state.state, "draining");
        let cap = sup.capacity_frame(now);
        assert_eq!(cap.body["slots"], json!([]));
        sup.refresh_snapshot("connected", None, None);
        assert_eq!(sup.snapshot.update.state, "draining");

        let envelope = r#"{"v":1,"id":"t_drain","kind":"task"}"#;
        let assign = assign_frame(&task_seed, "t_drain", "req-drain", "conn-1", envelope);
        let rejected = sup.handle_task_assign(&assign.body, now).await.unwrap();
        assert_eq!(rejected[0].frame_kind(), Some(FrameKind::TaskReject));
        assert_eq!(rejected[0].body["reason"], "no_capacity");
        assert!(!sup.active_update_tasks());

        sup.tasks
            .put(TaskRecord {
                task_id: "t_active".into(),
                request_id: "req-active".into(),
                backend_id: "gvx-test".into(),
                revision: 1,
                state: "running".into(),
                slot_id: None,
                accepted_at_ms: now,
                started_at_ms: Some(now),
                finished_at_ms: None,
                session_dir: None,
                detail: None,
                workspace: None,
            })
            .unwrap();
        let mut frames = Vec::new();
        assert!(sup.maybe_commit_update_restart(now, &mut frames).is_none());
        assert_eq!(sup.update_store.state.state, "draining");
        sup.tasks
            .set_state("t_active", "finished", now + 1, None)
            .unwrap();
        let exit = sup
            .maybe_commit_update_restart(now + 1, &mut frames)
            .unwrap();
        assert_eq!(exit.version, "0.3.0");
        assert_eq!(sup.update_store.state.state, "restarting");
        assert!(frames.iter().any(|f| {
            f.frame_kind() == Some(FrameKind::UpdateStatus) && f.body["state"] == "restarting"
        }));
        assert!(exit.staged_path.is_file());
    }

    #[tokio::test]
    async fn update_withdraw_clears_staging_and_reverts_to_idle() {
        let (_dir, mut sup, sched_seed, _task_seed) = fixture().await;
        let now = now_ms();
        let aid = "art_0123456789abcdef01234567";
        install_ok_preparer(&mut sup, aid);
        let offer = signed_update_frame(
            &sched_seed,
            "update.offer",
            sample_update_offer(
                "up_0123456789abcdef01234567",
                "0.3.0",
                fh_protocol::version::build_target(),
                aid,
                now + 60_000,
            ),
        );
        sup.handle_update_offer(&offer, now).unwrap();
        let event = next_update_event(&mut sup).await;
        sup.handle_worker(event).await;
        assert!(sup.update_draining);
        let staged = update::package_path(&sup.paths, aid);
        assert!(staged.is_file());
        let withdraw = signed_update_frame(
            &sched_seed,
            "update.withdraw",
            json!({
                "version": "0.3.0",
                "artifact_id": aid,
                "reason": "version_deleted"
            }),
        );
        let frames = sup.handle_update_withdraw(&withdraw, now).unwrap();
        assert!(frames.iter().any(|f| {
            f.frame_kind() == Some(FrameKind::UpdateStatus)
                && f.body["state"] == "idle"
                && f.body["reason"] == "withdrawn"
        }));
        assert!(!sup.update_draining);
        assert!(sup.update_offer.is_none());
        assert_eq!(sup.update_store.state.state, "idle");
        assert!(!staged.exists());
    }

    #[tokio::test]
    async fn staged_file_is_not_applied_offline_until_a_new_offer_is_validated() {
        let (_dir, mut sup, sched_seed, _task_seed) = fixture().await;
        let now = now_ms();
        let aid = "art_0123456789abcdef01234567";
        install_ok_preparer(&mut sup, aid);
        sup.update_connected = false;
        let offer1 = signed_update_frame(
            &sched_seed,
            "update.offer",
            sample_update_offer(
                "up_0123456789abcdef01234567",
                "0.3.0",
                fh_protocol::version::build_target(),
                aid,
                now + 60_000,
            ),
        );
        sup.handle_update_offer(&offer1, now).unwrap();
        let event = next_update_event(&mut sup).await;
        let frames = sup.handle_worker(event).await;
        assert!(frames.is_empty());
        assert_eq!(sup.update_store.state.state, "staged");
        assert!(!sup.update_draining);
        let mut extra = Vec::new();
        assert!(sup.maybe_commit_update_restart(now, &mut extra).is_none());

        sup.update_connected = true;
        sup.update_offer = None;
        let offer2 = signed_update_frame(
            &sched_seed,
            "update.offer",
            sample_update_offer(
                "up_aaaaaaaaaaaaaaaaaaaaaaaa",
                "0.3.0",
                fh_protocol::version::build_target(),
                aid,
                now + 60_000,
            ),
        );
        let accepted = sup.handle_update_offer(&offer2, now).unwrap();
        assert_eq!(accepted[0].body["offer_id"], "up_aaaaaaaaaaaaaaaaaaaaaaaa");
        let event = next_update_event(&mut sup).await;
        let frames = sup.handle_worker(event).await;
        assert!(frames.iter().any(|f| f.body["state"] == "draining"));
        assert!(sup.update_draining);
    }

    #[tokio::test]
    async fn auth_expired_worker_is_refreshed_with_new_offer_before_retry() {
        let (_dir, mut sup, sched_seed, _task_seed) = fixture().await;
        let now = now_ms();
        let aid = "art_0123456789abcdef01234567";
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_prep = calls.clone();
        let staged = update::package_path(&sup.paths, aid);
        sup.update_preparer = Some(Arc::new(move |_offer| {
            if calls_for_prep.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                return Err(update::UpdateWorkerError::AuthExpired);
            }
            if let Some(parent) = staged.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::write(&staged, b"new").unwrap();
            Ok(())
        }));
        let offer1 = signed_update_frame(
            &sched_seed,
            "update.offer",
            sample_update_offer(
                "up_0123456789abcdef01234567",
                "0.3.0",
                fh_protocol::version::build_target(),
                aid,
                now + 60_000,
            ),
        );
        sup.handle_update_offer(&offer1, now).unwrap();
        let first_event = next_update_event(&mut sup).await;
        let offer2 = signed_update_frame(
            &sched_seed,
            "update.offer",
            sample_update_offer(
                "up_bbbbbbbbbbbbbbbbbbbbbbbb",
                "0.3.0",
                fh_protocol::version::build_target(),
                aid,
                now + 60_000,
            ),
        );
        assert!(sup.handle_update_offer(&offer2, now).unwrap().is_empty());
        let refreshed = sup.handle_worker(first_event).await;
        assert!(refreshed.is_empty());
        assert_eq!(
            sup.update_store.state.offer_id,
            "up_bbbbbbbbbbbbbbbbbbbbbbbb"
        );
        assert_eq!(sup.update_store.state.state, "downloading");
        let retry_frames = sup.update_retry_or_progress_frames(now_ms());
        assert!(retry_frames.is_empty());
        assert!(sup.update_worker_artifact.is_some());
        let second_event = next_update_event(&mut sup).await;
        let frames = sup.handle_worker(second_event).await;
        let statuses: Vec<&Frame> = frames
            .iter()
            .filter(|f| f.frame_kind() == Some(FrameKind::UpdateStatus))
            .collect();
        assert_eq!(statuses[0].body["offer_id"], "up_bbbbbbbbbbbbbbbbbbbbbbbb");
        assert_eq!(statuses[0].body["state"], "staged");
        assert!(sup.update_draining);
    }

    fn https_manifest(seed: &str) -> Value {
        let entries = [
            ("rungvx", "rungvx.exe", b"runner".as_slice()),
            ("image", "image.tar", b"image".as_slice()),
            ("workload", "freehand-mbt.exe", b"workload".as_slice()),
        ];
        let artifacts: Vec<Artifact> = entries
            .iter()
            .map(|(role, name, data)| Artifact {
                role: (*role).into(),
                name: (*name).into(),
                digest: format!("sha256:{}", hex::encode(Sha256::digest(data))),
                size: data.len() as u64,
                transport: "https".into(),
                meta: None,
            })
            .collect();
        let mut manifest = Manifest {
            v: 1,
            backend_id: "gvx-https".into(),
            revision: 2,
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

    async fn https_fixture() -> (tempfile::TempDir, Supervisor, String) {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let sched_seed = hex::encode([7u8; 32]);
        let sched_pub = signing_public_key_hex(&sched_seed).unwrap();
        let manifest_value = https_manifest(&sched_seed);
        {
            let mut store = BackendStore::open(&paths).unwrap();
            store.receive_offer(&manifest_value, &sched_pub).unwrap();
        }
        let mut sup = Supervisor::open_with_options(
            paths,
            NodeOptions {
                extra_root_der: None,
                executor: None,
                ..NodeOptions::default()
            },
        )
        .await
        .unwrap();
        sup.scheduler_pub = sched_pub;
        (dir, sup, sched_seed)
    }

    fn https_grant(manifest: &Manifest) -> DownloadGrant {
        DownloadGrant {
            backend_id: manifest.backend_id.clone(),
            revision: manifest.revision,
            artifacts: manifest
                .artifacts
                .iter()
                .map(|artifact| ArtifactGrant {
                    role: artifact.role.clone(),
                    name: artifact.name.clone(),
                    url: "https://127.0.0.1:1/artifact".into(),
                    token: "token".into(),
                    expires_at: i64::MAX,
                    digest: artifact.digest.clone(),
                    size: artifact.size,
                })
                .collect(),
        }
    }

    #[tokio::test]
    async fn duplicate_download_grant_does_not_spawn_second_wave() {
        let (_dir, mut sup, sched_seed) = https_fixture().await;
        let manifest: Manifest = serde_json::from_value(https_manifest(&sched_seed)).unwrap();
        let grant = https_grant(&manifest);
        let key = ("gvx-https".to_owned(), 2);
        sup.start_downloads(grant.clone()).unwrap();
        assert_eq!(sup.downloads.get(&key).unwrap().pending, 3);
        sup.start_downloads(grant).unwrap();
        assert_eq!(sup.downloads.get(&key).unwrap().pending, 3);
    }

    #[tokio::test]
    async fn download_failure_retries_with_backoff_and_success_clears_retry() {
        let (_dir, mut sup, sched_seed) = https_fixture().await;
        let manifest: Manifest = serde_json::from_value(https_manifest(&sched_seed)).unwrap();
        let key = ("gvx-https".to_owned(), 2);
        let frames = sup.finish_download_batch(
            "gvx-https",
            2,
            Vec::new(),
            Some((DownloadErrorKind::Transient, "nginx 502".into())),
            1_000,
        );
        assert!(frames.is_empty());
        let state = sup.download_retries.get(&key).unwrap();
        assert_eq!(state.attempts, 1);
        assert_eq!(state.next_at_ms, Some(3_000));
        assert!(sup.backend.manifest_staged(2, &sup.scheduler_pub).is_ok());
        assert!(sup.download_retry_frames(2_999).is_empty());
        let retry = sup.download_retry_frames(3_000);
        assert_eq!(retry.len(), 1);
        assert_eq!(retry[0].frame_kind(), Some(FrameKind::BackendAccept));
        assert_eq!(retry[0].body["missing"].as_array().unwrap().len(), 3);
        assert!(sup.download_retries.get(&key).unwrap().next_at_ms.is_none());

        let downloaded: Vec<DownloadedArtifact> = manifest
            .artifacts
            .iter()
            .map(|artifact| DownloadedArtifact {
                role: artifact.role.clone(),
                name: artifact.name.clone(),
                bytes: artifact.size,
                ms: 1,
            })
            .collect();
        let frames = sup.finish_download_batch("gvx-https", 2, downloaded, None, 4_000);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].frame_kind(), Some(FrameKind::BackendAccept));
        assert_eq!(frames[0].body["downloaded"].as_array().unwrap().len(), 3);
        assert!(!sup.download_retries.contains_key(&key));
    }

    #[tokio::test]
    async fn repeated_integrity_failures_stop_after_limit_and_reject() {
        let (_dir, mut sup, _sched_seed) = https_fixture().await;
        let key = ("gvx-https".to_owned(), 2);
        for attempt in 1..=2u32 {
            let frames = sup.finish_download_batch(
                "gvx-https",
                2,
                Vec::new(),
                Some((
                    DownloadErrorKind::Integrity,
                    "downloaded artifact failed digest verification".into(),
                )),
                1_000 * i64::from(attempt),
            );
            assert!(frames.is_empty());
            assert_eq!(sup.download_retries.get(&key).unwrap().attempts, attempt);
            assert!(sup.backend.manifest_staged(2, &sup.scheduler_pub).is_ok());
        }
        let frames = sup.finish_download_batch(
            "gvx-https",
            2,
            Vec::new(),
            Some((
                DownloadErrorKind::Integrity,
                "downloaded artifact failed digest verification".into(),
            )),
            5_000,
        );
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].frame_kind(), Some(FrameKind::BackendReject));
        assert!(!sup.download_retries.contains_key(&key));
        assert!(sup.backend.manifest_staged(2, &sup.scheduler_pub).is_err());
    }

    #[test]
    fn download_failure_priority_and_backoff_are_bounded() {
        assert_eq!(
            merge_download_failure(
                Some((DownloadErrorKind::Integrity, "bad digest".into())),
                DownloadErrorKind::Transient,
                "path missing".into(),
            ),
            (DownloadErrorKind::Integrity, "bad digest".to_owned())
        );
        assert_eq!(
            merge_download_failure(
                Some((DownloadErrorKind::Transient, "502".into())),
                DownloadErrorKind::Auth,
                "401".into(),
            ),
            (DownloadErrorKind::Auth, "401".to_owned())
        );
        assert_eq!(download_retry_delay_ms(1), 2_000);
        assert_eq!(download_retry_delay_ms(2), 4_000);
        assert_eq!(download_retry_delay_ms(3), 8_000);
        assert_eq!(download_retry_delay_ms(10), 30_000);
    }

    #[tokio::test]
    async fn startup_repairs_missing_active_revision_and_hides_stale_slots() {
        let (_dir, sup, _sched_seed, _task_seed) = fixture().await;
        let paths = sup.paths.clone();
        assert!(sup.backend.active().is_some());
        assert!(!sup.pool.slots().is_empty());
        drop(sup);
        std::fs::remove_dir_all(paths.backend_dir().join("revisions").join("1")).unwrap();
        let sup = Supervisor::open_with_options(paths, NodeOptions::default())
            .await
            .unwrap();
        assert!(sup.backend.active().is_none());
        assert!(sup.pool.slots().is_empty());
        let cap = sup.capacity_frame(123);
        assert_eq!(cap.body["slots"], json!([]));
        let record = sup.backend.record("gvx-test", 1).unwrap();
        assert_eq!(record.state, "rejected");
        assert_eq!(record.health.as_deref(), Some("missing_files"));
    }
}
