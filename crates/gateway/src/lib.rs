//! Tokio actor owning the single OpenShell client. The UI never touches async.

pub mod gvx;

use fh_core::{
    Command, CreateSandboxRequest, Event, GatewayConfig, ImageInfo, SandboxInfo, TaskOutcome,
    TaskSettings, TaskSubmit,
};
use fh_task::{
    Crosscheck, Ledger, TaskSigner, TerminalRecord, crosscheck, fresh_id_nonce, fresh_request_id,
};
use futures::StreamExt;
use openshell_sdk::ExecOptions;
use openshell_sdk::{
    ClientConfig, DeleteOptions, ListOptions, OpenShellClient, SandboxSpec, WatchEvent,
    WatchOptions,
};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::JoinHandle as ThreadHandle;
use std::time::Duration;
use tokio::task::JoinHandle as TaskHandle;
type ActorThread = ThreadHandle<()>;
type LogTask = TaskHandle<()>;

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Raw exec/result artifacts for one task run, before cross-check.
pub struct TaskRun {
    pub exit_code: i32,
    pub terminal_line: Option<String>,
    pub result_head: String,
    pub meta: Option<serde_json::Value>,
}

/// The async capabilities the actor needs. A trait so the loop is testable
/// without a gateway, a network, or a model API.
pub trait GatewayBackend: Send {
    fn health(&mut self) -> BoxFuture<'_, Result<HealthSnapshot, String>>;
    fn list(&mut self) -> BoxFuture<'_, Result<Vec<SandboxInfo>, String>>;
    /// Local OCI tars available to the compute driver (gvx). The SDK backend
    /// has no image API and returns an empty list.
    fn list_images(&mut self) -> BoxFuture<'_, Result<Vec<ImageInfo>, String>>;
    fn create(&mut self, request: CreateSandboxRequest) -> BoxFuture<'_, Result<(), String>>;
    fn delete(&mut self, name: String) -> BoxFuture<'_, Result<(), String>>;
    /// Stop/start preserve the sandbox and its filesystem. Used for idle
    /// parking because this compute driver does not support suspend/resume.
    fn stop(&mut self, name: String) -> BoxFuture<'_, Result<(), String>>;
    fn start(&mut self, name: String) -> BoxFuture<'_, Result<(), String>>;
    /// Spawns the log stream; the returned handle is aborted on StopLogs/Shutdown.
    fn watch_logs(
        &mut self,
        name: String,
        events: Sender<Event>,
    ) -> BoxFuture<'_, Result<LogTask, String>>;
    /// Run one FHSP task: exec with the envelope on stdin, then read the two
    /// cross-check artifacts. The workload output stays data, never commands.
    fn run_task(
        &mut self,
        sandbox: String,
        session: String,
        gateway_key: String,
        envelope_line: String,
        request_id: String,
    ) -> BoxFuture<'_, Result<TaskRun, String>>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthSnapshot {
    pub version: String,
    pub status: String,
}

/// Connects lazily: all async work stays on the actor thread.
pub struct SdkBackend {
    config: GatewayConfig,
    binary: String,
    client: Option<OpenShellClient>,
}

impl SdkBackend {
    pub fn new(config: GatewayConfig, binary: String) -> Self {
        Self {
            config,
            binary,
            client: None,
        }
    }

    async fn client(&mut self) -> Result<&OpenShellClient, String> {
        if self.client.is_none() {
            let mut config = ClientConfig::new(self.config.endpoint.clone());
            config.insecure_skip_verify = self.config.insecure_skip_verify;
            self.client = Some(
                OpenShellClient::connect(config)
                    .await
                    .map_err(|e| format!("connect failed: {e}"))?,
            );
        }
        Ok(self.client.as_ref().expect("client just connected"))
    }
}

impl GatewayBackend for SdkBackend {
    fn health(&mut self) -> BoxFuture<'_, Result<HealthSnapshot, String>> {
        Box::pin(async move {
            let health = self
                .client()
                .await?
                .health()
                .await
                .map_err(|e| format!("health failed: {e}"))?;
            Ok(HealthSnapshot {
                version: health.version,
                status: format!("{:?}", health.status),
            })
        })
    }

    fn list(&mut self) -> BoxFuture<'_, Result<Vec<SandboxInfo>, String>> {
        Box::pin(async move {
            let sandboxes = self
                .client()
                .await?
                .list_all_sandboxes(ListOptions::default())
                .await
                .map_err(|e| format!("list failed: {e}"))?;
            Ok(sandboxes
                .into_iter()
                .map(|sandbox| SandboxInfo {
                    name: sandbox.name,
                    phase: format!("{:?}", sandbox.phase),
                    workspace: sandbox.workspace,
                    id: sandbox.id,
                })
                .collect())
        })
    }

    fn list_images(&mut self) -> BoxFuture<'_, Result<Vec<ImageInfo>, String>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn create(&mut self, request: CreateSandboxRequest) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            // Build argv before moving the owned fields into the spec.
            let command = request.command_args();
            let spec = SandboxSpec {
                name: Some(request.name),
                image: Some(request.image),
                command,
                ..Default::default()
            };
            self.client()
                .await?
                .create_sandbox(spec)
                .await
                .map_err(|e| format!("create failed: {e}"))?;
            Ok(())
        })
    }

    fn delete(&mut self, name: String) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            self.client()
                .await?
                .delete_sandbox(&name, DeleteOptions::default())
                .await
                .map_err(|e| format!("delete failed: {e}"))?;
            Ok(())
        })
    }

    fn stop(&mut self, name: String) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            self.client()
                .await?
                .stop_sandbox(&name)
                .await
                .map_err(|e| format!("stop failed: {e}"))?;
            Ok(())
        })
    }

    fn start(&mut self, name: String) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            self.client()
                .await?
                .start_sandbox(&name)
                .await
                .map_err(|e| format!("start failed: {e}"))?;
            Ok(())
        })
    }

    fn watch_logs(
        &mut self,
        name: String,
        events: Sender<Event>,
    ) -> BoxFuture<'_, Result<LogTask, String>> {
        Box::pin(async move {
            let client = self.client().await?.clone();
            Ok(tokio::spawn(async move {
                let options = WatchOptions {
                    follow_logs: true,
                    log_tail_lines: 50,
                    ..Default::default()
                };
                let mut stream = Box::pin(client.watch_logs(&name, options));
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(WatchEvent::Log { line, .. }) => {
                            let _ = events.send(Event::Log {
                                name: name.clone(),
                                level: line.level,
                                message: line.message,
                            });
                        }
                        Ok(WatchEvent::Warning { message }) => {
                            let _ = events.send(Event::LogEnded {
                                name: name.clone(),
                                reason: message,
                            });
                        }
                        Err(error) => {
                            let _ = events.send(Event::LogEnded {
                                name: name.clone(),
                                reason: format!("{error}"),
                            });
                            break;
                        }
                        _ => {}
                    }
                }
            }))
        })
    }
    fn run_task(
        &mut self,
        sandbox: String,
        session: String,
        gateway_key: String,
        envelope_line: String,
        _request_id: String,
    ) -> BoxFuture<'_, Result<TaskRun, String>> {
        Box::pin(async move {
            // openshell-sdk's ExecOptions exposes no request_id field, so the FHSP id
            // is recorded in the exec ledger but cannot be sent on the exec RPC.
            let binary = self.binary.clone();
            let client = self.client().await?;
            let args = vec![
                binary,
                "--session".to_owned(),
                session.clone(),
                "--gateway-key".to_owned(),
                gateway_key,
            ];
            let options = ExecOptions {
                workdir: Some(session.clone()),
                stdin: Some(format!("{envelope_line}\n").into_bytes()),
                no_login_shell: true,
                timeout: Some(Duration::from_secs(600)),
                ..Default::default()
            };
            let run = client
                .exec(&sandbox, &args, options)
                .await
                .map_err(|e| format!("task exec failed: {e}"))?;
            let stdout = String::from_utf8_lossy(&run.stdout);
            let terminal_line = stdout.lines().next().map(str::to_owned);
            let result_head =
                read_first_line(client, &sandbox, &format!("{session}/log/result.md")).await?;
            let meta_body =
                read_first_line(client, &sandbox, &format!("{session}/.state/meta.json")).await?;
            let meta = if meta_body.is_empty() {
                None
            } else {
                Some(serde_json::from_str(&meta_body).map_err(|e| format!("bad meta.json: {e}"))?)
            };
            Ok(TaskRun {
                exit_code: run.exit_code,
                terminal_line,
                result_head,
                meta,
            })
        })
    }
}

async fn read_first_line(
    client: &OpenShellClient,
    sandbox: &str,
    path: &str,
) -> Result<String, String> {
    let args = vec!["cat".to_owned(), path.to_owned()];
    let options = ExecOptions {
        no_login_shell: true,
        timeout: Some(Duration::from_secs(30)),
        ..Default::default()
    };
    let result = client
        .exec(sandbox, &args, options)
        .await
        .map_err(|e| format!("read {path}: {e}"))?;
    let body = String::from_utf8_lossy(&result.stdout);
    Ok(body.lines().next().unwrap_or("").to_owned())
}

/// Handle held by the UI. Dropping it stops the actor thread.
pub struct GatewayHandle {
    commands: tokio::sync::mpsc::UnboundedSender<Command>,
    events: Receiver<Event>,
    thread: Option<ActorThread>,
}

impl GatewayHandle {
    pub fn start(config: GatewayConfig, settings: TaskSettings) -> Self {
        let (commands, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        let (evt_tx, events) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build tokio runtime");
            let binary = settings.binary.clone();
            if std::env::var("FH_BACKEND").ok().as_deref() == Some("gvx") {
                runtime.block_on(run_actor(
                    gvx::GvxBackend::new(gvx::GvxConfig::from_env()),
                    settings,
                    cmd_rx,
                    evt_tx,
                ));
            } else {
                runtime.block_on(run_actor(
                    SdkBackend::new(config, binary),
                    settings,
                    cmd_rx,
                    evt_tx,
                ));
            }
        });
        Self {
            commands,
            events,
            thread: Some(thread),
        }
    }

    /// Never blocks the UI thread. Unbounded so Shutdown always gets through.
    pub fn post(&self, command: Command) {
        let _ = self.commands.send(command);
    }

    /// Drain every pending event. Returns true when the UI should repaint.
    pub fn drain(&self, mut apply: impl FnMut(Event)) -> bool {
        let mut changed = false;
        while let Ok(event) = self.events.try_recv() {
            apply(event);
            changed = true;
        }
        changed
    }

    pub fn shutdown(&mut self) {
        self.post(Command::Shutdown);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for GatewayHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

pub async fn run_actor<B: GatewayBackend>(
    mut backend: B,
    settings: TaskSettings,
    mut commands: tokio::sync::mpsc::UnboundedReceiver<Command>,
    events: Sender<Event>,
) {
    emit_health(&events, &mut backend).await;
    refresh_list(&events, &mut backend).await;
    let mut log_task: Option<LogTask> = None;
    let signer = TaskSigner::from_seed(&settings.seed_hex).ok();
    let mut ledger = Ledger::open(settings.ledger_dir.clone()).ok();

    let mut last_used: HashMap<String, std::time::Instant> = HashMap::new();
    let poll = Duration::from_millis(settings.idle_timeout_ms.clamp(50, 1000));
    loop {
        let command = if settings.idle_timeout_ms > 0 {
            match tokio::time::timeout(poll, commands.recv()).await {
                Ok(Some(command)) => command,
                Ok(None) => break,
                Err(_) => {
                    auto_stop_idle(
                        &events,
                        &mut backend,
                        &mut last_used,
                        settings.idle_timeout_ms,
                    )
                    .await;
                    continue;
                }
            }
        } else {
            match commands.recv().await {
                Some(command) => command,
                None => break,
            }
        };
        match command {
            Command::RefreshHealth => emit_health(&events, &mut backend).await,
            Command::ListSandboxes => refresh_list(&events, &mut backend).await,
            Command::ListImages => refresh_images(&events, &mut backend).await,
            Command::CreateSandbox(request) => {
                let name = request.name.clone();
                match backend.create(request).await {
                    Ok(()) => {
                        let _ = events.send(Event::Notice(format!("created {name}")));
                        refresh_list(&events, &mut backend).await;
                    }
                    Err(message) => {
                        let _ = events.send(Event::Error(message));
                    }
                }
            }
            Command::StopSandbox(name) => match backend.stop(name.clone()).await {
                Ok(()) => {
                    let _ = events.send(Event::Notice(format!("stopped {name}")));
                    refresh_list(&events, &mut backend).await;
                }
                Err(message) => {
                    let _ = events.send(Event::Error(message));
                }
            },
            Command::StartSandbox(name) => match backend.start(name.clone()).await {
                Ok(()) => {
                    let _ = events.send(Event::Notice(format!("started {name}")));
                    refresh_list(&events, &mut backend).await;
                }
                Err(message) => {
                    let _ = events.send(Event::Error(message));
                }
            },
            Command::DeleteSandbox(name) => match backend.delete(name.clone()).await {
                Ok(()) => {
                    let _ = events.send(Event::Notice(format!("deleted {name}")));
                    refresh_list(&events, &mut backend).await;
                }
                Err(message) => {
                    let _ = events.send(Event::Error(message));
                }
            },
            Command::WatchLogs(name) => {
                if let Some(task) = log_task.take() {
                    task.abort();
                }
                match backend.watch_logs(name, events.clone()).await {
                    Ok(task) => log_task = Some(task),
                    Err(message) => {
                        let _ = events.send(Event::Error(message));
                    }
                }
            }
            Command::StopLogs => {
                if let Some(task) = log_task.take() {
                    task.abort();
                }
            }
            Command::SubmitTask(request) => {
                last_used.insert(request.sandbox.clone(), std::time::Instant::now());
                handle_task(
                    &events,
                    &mut backend,
                    signer.as_ref(),
                    ledger.as_mut(),
                    &settings,
                    request,
                )
                .await;
            }
            Command::Shutdown => break,
        }
    }
    if let Some(task) = log_task {
        task.abort();
    }
}

async fn refresh_images<B: GatewayBackend>(events: &Sender<Event>, backend: &mut B) {
    let event = match backend.list_images().await {
        Ok(images) => Event::Images(images),
        Err(message) => Event::Error(message),
    };
    let _ = events.send(event);
}

async fn auto_stop_idle<B: GatewayBackend>(
    events: &Sender<Event>,
    backend: &mut B,
    last_used: &mut HashMap<String, std::time::Instant>,
    timeout_ms: u64,
) {
    let now = std::time::Instant::now();
    let due: Vec<String> = last_used
        .iter()
        .filter(|(_, seen)| now.duration_since(**seen).as_millis() >= timeout_ms as u128)
        .map(|(name, _)| name.clone())
        .collect();
    for name in due {
        match backend.stop(name.clone()).await {
            Ok(()) => {
                last_used.remove(&name);
                let _ = events.send(Event::Notice(format!("auto-stopped idle sandbox {name}")));
            }
            Err(error) => {
                let _ = events.send(Event::Error(format!("auto-stop {name}: {error}")));
            }
        }
    }
}

async fn handle_task<B: GatewayBackend>(
    events: &Sender<Event>,
    backend: &mut B,
    signer: Option<&TaskSigner>,
    ledger: Option<&mut Ledger>,
    settings: &TaskSettings,
    request: TaskSubmit,
) {
    let signer = match signer {
        Some(value) => value,
        None => {
            let _ = events.send(Event::TaskFinished(TaskOutcome {
                id: String::new(),
                status: "error".to_owned(),
                summary: String::new(),
                detail: "task signing seed is not configured (FH_TASK_SEED)".to_owned(),
            }));
            return;
        }
    };
    let ledger = match ledger {
        Some(value) => value,
        None => {
            let _ = events.send(Event::TaskFinished(TaskOutcome {
                id: String::new(),
                status: "error".to_owned(),
                summary: String::new(),
                detail: "ledger could not be opened".to_owned(),
            }));
            return;
        }
    };
    let (id, nonce) = fresh_id_nonce();
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    let envelope = signer.issue(id.clone(), ts, nonce.clone(), request.text);
    let line = match envelope.to_line() {
        Ok(value) => value,
        Err(error) => {
            let _ = events.send(Event::TaskFinished(TaskOutcome {
                id,
                status: "error".to_owned(),
                summary: String::new(),
                detail: format!("envelope: {error}"),
            }));
            return;
        }
    };
    execute_envelope(
        events,
        backend,
        ledger,
        &signer.public_key_hex(),
        settings,
        request.sandbox,
        id,
        nonce,
        line,
    )
    .await;
}

/// Execute one already-issued envelope. The ledger reservation happens before
/// any backend call, so a replay can never reach the workload.
async fn execute_envelope<B: GatewayBackend>(
    events: &Sender<Event>,
    backend: &mut B,
    ledger: &mut Ledger,
    public_key_hex: &str,
    settings: &TaskSettings,
    sandbox: String,
    id: String,
    nonce: String,
    line: String,
) {
    let request_id = fresh_request_id();
    if let Err(reason) = ledger.reserve(&nonce, &id, &sandbox) {
        let _ = events.send(Event::TaskFinished(TaskOutcome {
            id,
            status: "rejected".to_owned(),
            summary: String::new(),
            detail: reason,
        }));
        return;
    }
    let session = settings
        .session
        .clone()
        .unwrap_or_else(|| format!("sessions/{id}"));
    let _ = events.send(Event::TaskStarted { id: id.clone() });
    let run = match backend
        .run_task(
            sandbox,
            session,
            public_key_hex.to_owned(),
            line,
            request_id.clone(),
        )
        .await
    {
        Ok(value) => value,
        Err(error) => {
            let _ = events.send(Event::TaskFinished(TaskOutcome {
                id,
                status: "error".to_owned(),
                summary: String::new(),
                detail: error,
            }));
            return;
        }
    };
    let parsed = run
        .terminal_line
        .as_deref()
        .and_then(|line| TerminalRecord::parse(line).ok());
    let outcome = match parsed {
        None => TaskOutcome {
            id: id.clone(),
            status: "error".to_owned(),
            summary: String::new(),
            detail: "no_terminal_record".to_owned(),
        },
        Some(record) if record.kind == "rejected" => TaskOutcome {
            id: id.clone(),
            status: "rejected".to_owned(),
            summary: String::new(),
            detail: record.reason.unwrap_or_default(),
        },
        Some(record) => {
            let input = Crosscheck {
                record: &record,
                exit_code: run.exit_code,
                result_head: &run.result_head,
                meta: run.meta.as_ref(),
                expected_id: &id,
            };
            match crosscheck(&input) {
                Ok(()) => TaskOutcome {
                    id: id.clone(),
                    status: record.status.unwrap_or_default(),
                    summary: record.summary.unwrap_or_default(),
                    detail: String::new(),
                },
                Err(error) => TaskOutcome {
                    id: id.clone(),
                    status: "error".to_owned(),
                    summary: record.summary.unwrap_or_default(),
                    detail: format!("inconsistent_record: {error}"),
                },
            }
        }
    };
    let _ = ledger.exec_audit(&request_id, &id, run.exit_code);
    let _ = events.send(Event::TaskFinished(outcome));
}

async fn emit_health<B: GatewayBackend>(events: &Sender<Event>, backend: &mut B) {
    let event = match backend.health().await {
        Ok(health) => Event::Health {
            version: health.version,
            status: health.status,
        },
        Err(message) => Event::Error(message),
    };
    let _ = events.send(event);
}

async fn refresh_list<B: GatewayBackend>(events: &Sender<Event>, backend: &mut B) {
    let event = match backend.list().await {
        Ok(sandboxes) => Event::Sandboxes(sandboxes),
        Err(message) => Event::Error(message),
    };
    let _ = events.send(event);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    struct FakeBackend;
    impl GatewayBackend for FakeBackend {
        fn health(&mut self) -> BoxFuture<'_, Result<HealthSnapshot, String>> {
            Box::pin(async {
                Ok(HealthSnapshot {
                    version: "0.1.12-fake".into(),
                    status: "Healthy".into(),
                })
            })
        }
        fn list(&mut self) -> BoxFuture<'_, Result<Vec<SandboxInfo>, String>> {
            Box::pin(async {
                Ok(vec![SandboxInfo {
                    name: "sb1".into(),
                    phase: "Ready".into(),
                    workspace: "default".into(),
                    id: "id1".into(),
                }])
            })
        }
        fn list_images(&mut self) -> BoxFuture<'_, Result<Vec<ImageInfo>, String>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn create(&mut self, request: CreateSandboxRequest) -> BoxFuture<'_, Result<(), String>> {
            Box::pin(async move {
                assert!(!request.name.is_empty());
                Ok(())
            })
        }
        fn delete(&mut self, name: String) -> BoxFuture<'_, Result<(), String>> {
            Box::pin(async move {
                assert_eq!(name, "sb1");
                Ok(())
            })
        }
        fn stop(&mut self, _name: String) -> BoxFuture<'_, Result<(), String>> {
            Box::pin(async { Ok(()) })
        }
        fn start(&mut self, _name: String) -> BoxFuture<'_, Result<(), String>> {
            Box::pin(async { Ok(()) })
        }
        fn watch_logs(
            &mut self,
            name: String,
            events: Sender<Event>,
        ) -> BoxFuture<'_, Result<LogTask, String>> {
            Box::pin(async move {
                Ok(tokio::spawn(async move {
                    let _ = events.send(Event::Log {
                        name,
                        level: "INFO".into(),
                        message: "hello".into(),
                    });
                }))
            })
        }
        fn run_task(
            &mut self,
            _sandbox: String,
            _session: String,
            _gateway_key: String,
            envelope_line: String,
            _request_id: String,
        ) -> BoxFuture<'_, Result<TaskRun, String>> {
            Box::pin(async move {
                let id = serde_json::from_str::<serde_json::Value>(&envelope_line)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("id")
                            .and_then(|id| id.as_str())
                            .map(str::to_owned)
                    })
                    .unwrap_or_default();
                let record = serde_json::json!({
                    "v": 1, "kind": "result", "id": id,
                    "status": "done", "summary": "ok", "meta": {"status": "done"},
                });
                Ok(TaskRun {
                    exit_code: 0,
                    terminal_line: Some(record.to_string()),
                    result_head: "# done".to_owned(),
                    meta: Some(serde_json::json!({"status":"done"})),
                })
            })
        }
    }

    struct CountingBackend {
        inner: FakeBackend,
        runs: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        stops: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }
    impl GatewayBackend for CountingBackend {
        fn health(&mut self) -> BoxFuture<'_, Result<HealthSnapshot, String>> {
            self.inner.health()
        }
        fn list(&mut self) -> BoxFuture<'_, Result<Vec<SandboxInfo>, String>> {
            self.inner.list()
        }
        fn list_images(&mut self) -> BoxFuture<'_, Result<Vec<ImageInfo>, String>> {
            self.inner.list_images()
        }
        fn create(&mut self, r: CreateSandboxRequest) -> BoxFuture<'_, Result<(), String>> {
            self.inner.create(r)
        }
        fn delete(&mut self, n: String) -> BoxFuture<'_, Result<(), String>> {
            self.inner.delete(n)
        }
        fn stop(&mut self, n: String) -> BoxFuture<'_, Result<(), String>> {
            self.stops.lock().unwrap().push(n.clone());
            self.inner.stop(n)
        }
        fn start(&mut self, n: String) -> BoxFuture<'_, Result<(), String>> {
            self.inner.start(n)
        }
        fn watch_logs(
            &mut self,
            n: String,
            e: Sender<Event>,
        ) -> BoxFuture<'_, Result<LogTask, String>> {
            self.inner.watch_logs(n, e)
        }
        fn run_task(
            &mut self,
            sandbox: String,
            session: String,
            key: String,
            line: String,
            request_id: String,
        ) -> BoxFuture<'_, Result<TaskRun, String>> {
            self.runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.run_task(sandbox, session, key, line, request_id)
        }
    }

    /// Poll with yield_now so the actor task can run on a shared worker.
    async fn next(evt_rx: &Receiver<Event>) -> Event {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if let Ok(event) = evt_rx.try_recv() {
                return event;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "event within timeout"
            );
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actor_handles_crud_and_log_stream() {
        let (commands, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        let (evt_tx, evt_rx) = mpsc::channel();
        let settings = TaskSettings {
            seed_hex: "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f".to_owned(),
            ledger_dir: std::env::temp_dir().join(format!("fh-gw-test-{}", std::process::id())),
            binary: "/sandbox/freehand-mbt.exe".to_owned(),
            session: None,
            idle_timeout_ms: 0,
        };
        let _ = std::fs::remove_dir_all(&settings.ledger_dir);
        let task = tokio::spawn(run_actor(FakeBackend, settings, cmd_rx, evt_tx));

        assert!(matches!(next(&evt_rx).await, Event::Health { .. }));
        assert!(matches!(next(&evt_rx).await, Event::Sandboxes(v) if v.len() == 1));

        commands
            .send(Command::CreateSandbox(CreateSandboxRequest {
                name: "sb2".into(),
                image: "img:1".into(),
                command: "sleep infinity".into(),
            }))
            .unwrap();
        assert!(matches!(next(&evt_rx).await, Event::Notice(text) if text.contains("created sb2")));
        assert!(matches!(next(&evt_rx).await, Event::Sandboxes(_)));

        commands.send(Command::WatchLogs("sb2".into())).unwrap();
        assert!(matches!(next(&evt_rx).await, Event::Log { message, .. } if message == "hello"));

        commands.send(Command::DeleteSandbox("sb1".into())).unwrap();
        assert!(matches!(next(&evt_rx).await, Event::Notice(text) if text.contains("deleted sb1")));
        assert!(matches!(next(&evt_rx).await, Event::Sandboxes(_)));

        commands.send(Command::Shutdown).unwrap();
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .expect("actor stopped")
            .expect("no panic");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actor_runs_task_with_crosscheck() {
        let (commands, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        let (evt_tx, evt_rx) = mpsc::channel();
        let settings = TaskSettings {
            seed_hex: "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f".to_owned(),
            ledger_dir: std::env::temp_dir()
                .join(format!("fh-gw-task-test-{}", std::process::id())),
            binary: "/sandbox/freehand-mbt.exe".to_owned(),
            session: None,
            idle_timeout_ms: 0,
        };
        let _ = std::fs::remove_dir_all(&settings.ledger_dir);
        let task = tokio::spawn(run_actor(FakeBackend, settings, cmd_rx, evt_tx));

        assert!(matches!(next(&evt_rx).await, Event::Health { .. }));
        assert!(matches!(next(&evt_rx).await, Event::Sandboxes(_)));
        commands
            .send(Command::SubmitTask(TaskSubmit {
                text: "do the thing".into(),
                sandbox: "sb1".into(),
            }))
            .unwrap();
        assert!(matches!(next(&evt_rx).await, Event::TaskStarted { .. }));
        let outcome = match next(&evt_rx).await {
            Event::TaskFinished(outcome) => outcome,
            other => panic!("expected TaskFinished, got {other:?}"),
        };
        assert_eq!(outcome.status, "done", "detail={}", outcome.detail);

        commands.send(Command::Shutdown).unwrap();
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
    }

    fn assert_uuid_v4(value: &str) {
        assert_eq!(value.len(), 36, "uuid length: {value}");
        let bytes = value.as_bytes();
        for (i, byte) in bytes.iter().enumerate() {
            if matches!(i, 8 | 13 | 18 | 23) {
                assert_eq!(*byte, b'-', "uuid hyphen at {i}: {value}");
            } else {
                assert!(
                    (*byte as char).is_ascii_hexdigit(),
                    "uuid hex at {i}: {value}"
                );
            }
        }
        assert_eq!(bytes[14], b'4', "uuid version nibble: {value}");
        assert!(
            matches!(bytes[19], b'8' | b'9' | b'a' | b'b'),
            "uuid variant: {value}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn consecutive_tasks_write_distinct_uuid_v4_request_ids() {
        let dir = std::env::temp_dir().join(format!("fh-gw-reqid-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (commands, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        let (evt_tx, evt_rx) = mpsc::channel();
        let settings = TaskSettings {
            seed_hex: "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f".to_owned(),
            ledger_dir: dir.clone(),
            binary: "/sandbox/freehand-mbt.exe".to_owned(),
            session: None,
            idle_timeout_ms: 0,
        };
        let task = tokio::spawn(run_actor(FakeBackend, settings, cmd_rx, evt_tx));

        assert!(matches!(next(&evt_rx).await, Event::Health { .. }));
        assert!(matches!(next(&evt_rx).await, Event::Sandboxes(_)));
        for text in ["first task", "second task"] {
            commands
                .send(Command::SubmitTask(TaskSubmit {
                    text: text.into(),
                    sandbox: "sb1".into(),
                }))
                .unwrap();
            assert!(matches!(next(&evt_rx).await, Event::TaskStarted { .. }));
            let outcome = match next(&evt_rx).await {
                Event::TaskFinished(outcome) => outcome,
                other => panic!("expected TaskFinished, got {other:?}"),
            };
            assert_eq!(outcome.status, "done", "detail={}", outcome.detail);
        }
        commands.send(Command::Shutdown).unwrap();
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();

        let body = std::fs::read_to_string(dir.join("exec.jsonl")).expect("exec.jsonl exists");
        let rows: Vec<serde_json::Value> = body
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| serde_json::from_str(line).expect("exec audit row"))
            .collect();
        assert_eq!(rows.len(), 2, "one exec audit per task");
        let first = rows[0]["request_id"].as_str().expect("request_id");
        let second = rows[1]["request_id"].as_str().expect("request_id");
        assert_uuid_v4(first);
        assert_uuid_v4(second);
        assert_ne!(first, second, "each attempt needs a fresh request_id");
        assert_eq!(
            rows[0].as_object().unwrap().len(),
            3,
            "audit only stores id fields"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn idle_sandbox_is_stopped_after_timeout() {
        const SEED: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let dir = std::env::temp_dir().join(format!("fh-gw-idle-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let stops = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut backend = CountingBackend {
            inner: FakeBackend,
            runs: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            stops: stops.clone(),
        };
        let settings = TaskSettings {
            seed_hex: SEED.to_owned(),
            ledger_dir: dir,
            binary: "/sandbox/freehand-mbt.exe".to_owned(),
            session: Some("/sandbox/sessions/idle".to_owned()),
            idle_timeout_ms: 80,
        };
        let (commands, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        let (evt_tx, _evt_rx) = mpsc::channel();
        let actor = tokio::spawn(run_actor(backend, settings, cmd_rx, evt_tx));
        commands
            .send(Command::SubmitTask(TaskSubmit {
                text: "hello".to_owned(),
                sandbox: "sb1".to_owned(),
            }))
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            if !stops.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(stops.lock().unwrap().as_slice(), &["sb1".to_owned()]);
        commands.send(Command::Shutdown).unwrap();
        tokio::time::timeout(Duration::from_secs(3), actor)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replay_after_restart_is_rejected_without_executing_workload() {
        use std::sync::atomic::Ordering;
        const SEED: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let signer = TaskSigner::from_seed(SEED).unwrap();
        let dir = std::env::temp_dir().join(format!("fh-gw-replay-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let runs = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut backend = CountingBackend {
            inner: FakeBackend,
            runs: runs.clone(),
            stops: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        };
        let settings = TaskSettings {
            seed_hex: SEED.to_owned(),
            ledger_dir: dir.clone(),
            binary: "/sandbox/freehand-mbt.exe".to_owned(),
            session: Some("/sandbox/sessions/replay".to_owned()),
            idle_timeout_ms: 0,
        };
        let id = "t_replay".to_owned();
        let nonce = "a1".repeat(16);
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let envelope = signer.issue(id.clone(), ts, nonce.clone(), "do the thing".to_owned());
        let line = envelope.to_line().unwrap();
        let key = signer.public_key_hex();

        {
            let mut ledger = Ledger::open(dir.clone()).unwrap();
            let (evt_tx, evt_rx) = mpsc::channel();
            execute_envelope(
                &evt_tx,
                &mut backend,
                &mut ledger,
                &key,
                &settings,
                "sb1".to_owned(),
                id.clone(),
                nonce.clone(),
                line.clone(),
            )
            .await;
            assert!(matches!(evt_rx.try_recv(), Ok(Event::TaskStarted { .. })));
            match evt_rx.try_recv() {
                Ok(Event::TaskFinished(outcome)) => assert_eq!(outcome.status, "done"),
                other => panic!("expected done, got {other:?}"),
            }
        }
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "first run must execute once"
        );

        // Simulate a scheduler restart: a brand-new ledger over the same dir.
        {
            let mut restarted = Ledger::open(dir.clone()).unwrap();
            let (evt_tx, evt_rx) = mpsc::channel();
            execute_envelope(
                &evt_tx,
                &mut backend,
                &mut restarted,
                &key,
                &settings,
                "sb1".to_owned(),
                id.clone(),
                nonce.clone(),
                line.clone(),
            )
            .await;
            match evt_rx.try_recv() {
                Ok(Event::TaskFinished(outcome)) => {
                    assert_eq!(outcome.status, "rejected");
                    assert_eq!(outcome.detail, "replayed_nonce");
                }
                other => panic!("expected replay rejection, got {other:?}"),
            }
            assert!(
                evt_rx.try_recv().is_err(),
                "rejection must not start a task"
            );
        }
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "workload must not re-execute"
        );
    }

    /// Real FHSP loop: sign a task, exec it in a live sandbox, cross-check.
    /// Requires a sandbox (FH_E2E_SANDBOX, default e2e2) with the rebuilt workload and a session at
    /// /sandbox/sessions/e2erun; the model key lives only in the sandbox env.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires live gateway + a sandbox prepared with a model key"]
    async fn sdk_backend_live_task_end_to_end() {
        let seed = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let signer = fh_task::TaskSigner::from_seed(seed).unwrap();
        let (id, nonce) = fresh_id_nonce();
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let envelope = signer.issue(
            id.clone(),
            ts,
            nonce,
            "Reply with the single word READY and nothing else.".to_owned(),
        );
        let line = envelope.to_line().unwrap();

        let mut backend = SdkBackend::new(
            GatewayConfig::from_env(),
            "/sandbox/freehand-mbt.exe".to_owned(),
        );
        let run = backend
            .run_task(
                std::env::var("FH_E2E_SANDBOX").unwrap_or_else(|_| "e2e2".to_owned()),
                std::env::var("FH_E2E_SESSION")
                    .unwrap_or_else(|_| "/sandbox/sessions/e2erun".to_owned()),
                signer.public_key_hex(),
                line,
                fresh_request_id(),
            )
            .await
            .expect("live task run");

        println!("terminal={:?} exit={}", run.terminal_line, run.exit_code);
        println!("result_head={:?}", run.result_head);
        let record = TerminalRecord::parse(run.terminal_line.as_deref().expect("terminal line"))
            .expect("terminal record");
        let input = Crosscheck {
            record: &record,
            exit_code: run.exit_code,
            result_head: &run.result_head,
            meta: run.meta.as_ref(),
            expected_id: &id,
        };
        crosscheck(&input).expect("four-way cross-check");
        println!(
            "E2E OK: id={id} status={} summary={}",
            record.status.as_deref().unwrap_or("?"),
            record.summary.as_deref().unwrap_or("")
        );
    }

    /// Full create/list/delete lifecycle against a live gateway.
    /// Cleanup runs before any assertion so a failed create cannot leak a sandbox.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "creates and deletes a sandbox on a live OpenShell gateway"]
    async fn sdk_backend_crud_lifecycle() {
        let mut backend = SdkBackend::new(
            GatewayConfig::from_env(),
            "/sandbox/freehand-mbt.exe".to_owned(),
        );
        let secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs();
        let name = format!("m1-smoke-{secs}");

        let create = backend
            .create(CreateSandboxRequest {
                name: name.clone(),
                image: "fmbprobe:latest".into(),
                command: "sleep infinity".into(),
            })
            .await;
        let listed = backend.list().await;
        let found = listed
            .as_ref()
            .map(|items| items.iter().any(|item| item.name == name))
            .unwrap_or(false);
        let deleted = backend.delete(name.clone()).await;

        create.expect("create sandbox");
        assert!(found, "created sandbox must appear in list");
        deleted.expect("delete sandbox");
        let after = backend.list().await.expect("list after delete");
        assert!(
            !after.iter().any(|item| item.name == name),
            "sandbox must be gone"
        );
        println!("live CRUD ok: {name} created, listed, deleted");
    }

    /// Exercises the exact backend the UI uses against a live gateway.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires a live OpenShell gateway at OPENSHELL_GATEWAY_ENDPOINT"]
    async fn sdk_backend_reads_live_gateway() {
        let mut backend = SdkBackend::new(
            GatewayConfig::from_env(),
            "/sandbox/freehand-mbt.exe".to_owned(),
        );
        let health = backend.health().await.expect("live health");
        let sandboxes = backend.list().await.expect("live list");
        assert!(!health.version.is_empty());
        println!(
            "live gateway: version={} sandboxes={}",
            health.version,
            sandboxes.len()
        );
    }
}
