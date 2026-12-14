//! gvx-only compute backend: drives `rungvx` directly, with no OpenShell
//! gateway or SDK. Each sandbox is a long-lived guest process; each task is
//! a one-shot gvx run whose session is bind-mounted to the host.

use crate::{GatewayBackend, HealthSnapshot, TaskRun};
use fh_core::{CreateSandboxRequest, ImageInfo, SandboxInfo};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Command, Stdio};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// One process launch. Environment values are never derived into argv or logs.
#[derive(Clone)]
pub struct SpawnRequest {
    pub program: String,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub cwd: Option<PathBuf>,
    pub stdin: Option<Vec<u8>>,
    pub log_file: Option<PathBuf>,
}

/// Operator configuration. Environment values are never stored here.
#[derive(Clone, Debug)]
pub struct GvxConfig {
    pub rungvx: String,
    pub image: String,
    /// Host path to the Linux ELF64 workload used by task runs.
    pub binary: String,
    pub sessions: PathBuf,
    /// Optional dir with config.json/prompt.md copied into each task session.
    pub template: Option<PathBuf>,
    /// Environment names forwarded to the guest with `-e NAME`.
    pub env_keys: Vec<String>,
    pub host_ca_certs: bool,
}

fn flag(name: &str, default: bool) -> bool {
    match std::env::var(name)
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "0" | "false" | "no" | "off" => false,
        "1" | "true" | "yes" | "on" => true,
        _ => default,
    }
}

impl GvxConfig {
    pub fn from_env() -> Self {
        let sessions = std::env::var("GVX_SESSION_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("gvx-sessions"));
        let env_keys = std::env::var("GVX_ENV_KEYS")
            .unwrap_or_else(|_| "TOKENPLUS_API_KEY".to_owned())
            .split(',')
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(str::to_owned)
            .collect();
        Self {
            rungvx: std::env::var("GVX_RUNGVX").unwrap_or_else(|_| "rungvx".to_owned()),
            image: std::env::var("GVX_IMAGE").unwrap_or_default(),
            binary: std::env::var("GVX_BINARY").unwrap_or_default(),
            sessions,
            template: std::env::var("GVX_TEMPLATE")
                .ok()
                .filter(|s| !s.is_empty())
                .map(PathBuf::from),
            env_keys,
            host_ca_certs: flag("GVX_HOST_CA_CERTS", true),
        }
    }
}

/// A process observation returned by the runner.
#[derive(Clone, Debug)]
pub struct ProcessOutput {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// Process boundary so lifecycle tests never spawn real processes.
pub trait ProcessRunner: Send {
    fn spawn(&self, request: &SpawnRequest) -> Result<u32, String>;
    fn is_running(&self, pid: u32) -> bool;
    fn terminate(&self, pid: u32) -> Result<(), String>;
    fn run_capture(&self, request: &SpawnRequest) -> Result<ProcessOutput, String>;
}

/// Real process runner using std; works on Windows and Linux.
pub struct StdProcessRunner;

impl StdProcessRunner {
    fn apply(request: &SpawnRequest, cmd: &mut Command) {
        cmd.args(&request.args);
        for (name, value) in &request.env {
            cmd.env(name, value);
        }
        if let Some(cwd) = &request.cwd {
            cmd.current_dir(cwd);
        }
    }
}

impl ProcessRunner for StdProcessRunner {
    fn spawn(&self, request: &SpawnRequest) -> Result<u32, String> {
        let mut cmd = Command::new(&request.program);
        Self::apply(request, &mut cmd);
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if let Some(path) = &request.log_file {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(|e| format!("open log: {e}"))?;
            cmd.stdout(file.try_clone().map_err(|e| format!("clone log: {e}"))?);
            cmd.stderr(file);
        }
        let child = cmd.spawn().map_err(|e| format!("spawn rungvx: {e}"))?;
        Ok(child.id())
    }

    fn is_running(&self, pid: u32) -> bool {
        #[cfg(windows)]
        {
            let out = Command::new("tasklist")
                .args(["/FI", &format!("PID eq {pid}"), "/NH"])
                .output();
            matches!(out, Ok(o) if o.status.success()
                && String::from_utf8_lossy(&o.stdout).contains(&pid.to_string()))
        }
        #[cfg(not(windows))]
        {
            matches!(Command::new("kill").args(["-0", &pid.to_string()]).output(),
                Ok(o) if o.status.success())
        }
    }

    fn terminate(&self, pid: u32) -> Result<(), String> {
        #[cfg(windows)]
        let out = Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T", "/F"])
            .output();
        #[cfg(not(windows))]
        let out = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .output();
        match out {
            Ok(o) if o.status.success() || !self.is_running(pid) => Ok(()),
            Ok(o) => Err(format!(
                "terminate {pid}: {}",
                String::from_utf8_lossy(&o.stderr)
            )),
            Err(e) => Err(format!("terminate {pid}: {e}")),
        }
    }

    fn run_capture(&self, request: &SpawnRequest) -> Result<ProcessOutput, String> {
        // Redirect output to files rather than pipes: gvx can keep a pipe open
        // after the guest exits, which makes wait_with_output() hang forever.
        // Polling try_wait() gives the call a hard deadline.
        let tag = format!(
            "{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );
        let out_path = std::env::temp_dir().join(format!("fh-gvx-out-{tag}"));
        let err_path = std::env::temp_dir().join(format!("fh-gvx-err-{tag}"));
        let out_file =
            std::fs::File::create(&out_path).map_err(|e| format!("create stdout: {e}"))?;
        let err_file =
            std::fs::File::create(&err_path).map_err(|e| format!("create stderr: {e}"))?;
        let mut cmd = Command::new(&request.program);
        Self::apply(request, &mut cmd);
        cmd.stdin(Stdio::piped()).stdout(out_file).stderr(err_file);
        let mut child = cmd.spawn().map_err(|e| format!("spawn rungvx: {e}"))?;
        if let Some(bytes) = &request.stdin {
            use std::io::Write;
            let mut stdin = child.stdin.take().ok_or("no stdin")?;
            stdin
                .write_all(bytes)
                .map_err(|e| format!("write stdin: {e}"))?;
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        let status = loop {
            if let Some(status) = child.try_wait().map_err(|e| format!("poll rungvx: {e}"))? {
                break status;
            }
            if std::time::Instant::now() >= deadline {
                let _ = child.kill();
                let _ = std::fs::remove_file(&out_path);
                let _ = std::fs::remove_file(&err_path);
                return Err("rungvx did not exit within 120s".to_owned());
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        };
        let stdout = std::fs::read(&out_path).unwrap_or_default();
        let stderr = std::fs::read(&err_path).unwrap_or_default();
        let _ = std::fs::remove_file(&out_path);
        let _ = std::fs::remove_file(&err_path);
        Ok(ProcessOutput {
            exit_code: status.code().unwrap_or(-1),
            stdout,
            stderr,
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct SandboxState {
    id: String,
    name: String,
    pid: Option<u32>,
    phase: String,
    command: Vec<String>,
    session_dir: String,
    #[serde(default)]
    image: String,
}

/// Drives sandboxes and tasks through rungvx without OpenShell.
pub struct GvxBackend {
    config: GvxConfig,
    runner: Box<dyn ProcessRunner>,
    entries: HashMap<String, SandboxState>,
}

impl std::fmt::Debug for GvxBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GvxBackend")
            .field("rungvx", &self.config.rungvx)
            .field("image", &self.config.image)
            .field("sessions", &self.config.sessions)
            .field("sandboxes", &self.entries.len())
            .finish_non_exhaustive()
    }
}

impl GvxBackend {
    pub fn new(config: GvxConfig) -> Self {
        let mut entries = HashMap::new();
        if let Ok(rd) = std::fs::read_dir(&config.sessions) {
            for entry in rd.flatten() {
                let path = entry.path().join("state.json");
                if let Ok(body) = std::fs::read_to_string(&path)
                    && let Ok(state) = serde_json::from_str::<SandboxState>(&body)
                {
                    entries.insert(state.name.clone(), state);
                }
            }
        }
        Self {
            config,
            runner: Box::new(StdProcessRunner),
            entries,
        }
    }

    /// Test constructor with an injected process runner.
    pub fn with_runner(config: GvxConfig, runner: Box<dyn ProcessRunner>) -> Self {
        Self {
            config,
            runner,
            entries: HashMap::new(),
        }
    }

    fn safe_name(name: &str) -> String {
        name.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect()
    }

    fn session_dir(&self, name: &str) -> PathBuf {
        self.config.sessions.join(Self::safe_name(name))
    }

    fn save(state: &SandboxState) -> Result<(), String> {
        let dir = PathBuf::from(&state.session_dir);
        std::fs::create_dir_all(&dir).map_err(|e| format!("create session: {e}"))?;
        let body = serde_json::to_string_pretty(state).map_err(|e| format!("state json: {e}"))?;
        std::fs::write(dir.join("state.json"), body).map_err(|e| format!("write state: {e}"))
    }

    fn remove(state: &SandboxState) {
        let _ = std::fs::remove_dir_all(&state.session_dir);
    }

    fn long_lived_args(
        config: &GvxConfig,
        image: &str,
        session: &Path,
        command: &[String],
    ) -> Result<Vec<String>, String> {
        let image = if image.is_empty() {
            &config.image
        } else {
            image
        };
        if image.is_empty() {
            return Err("GVX_IMAGE is not configured".to_owned());
        }
        let mut argv = vec![
            "run".to_owned(),
            "-image".to_owned(),
            image.to_owned(),
            "-pull".to_owned(),
            "never".to_owned(),
            "-control-socket".to_owned(),
            session.join("control.sock").display().to_string(),
            "-mount".to_owned(),
            format!("type=bind,src={},dst=/session", session.display()),
            "-w".to_owned(),
            "/session".to_owned(),
        ];
        argv.push("--".to_owned());
        if command.is_empty() {
            argv.extend(["sleep".to_owned(), "infinity".to_owned()]);
        } else {
            argv.extend(command.iter().cloned());
        }
        Ok(argv)
    }

    fn launch(
        config: &GvxConfig,
        runner: &dyn ProcessRunner,
        state: &SandboxState,
    ) -> Result<u32, String> {
        let session = PathBuf::from(&state.session_dir);
        std::fs::create_dir_all(&session).map_err(|e| format!("create session: {e}"))?;
        let request = SpawnRequest {
            program: config.rungvx.clone(),
            args: Self::long_lived_args(config, &state.image, &session, &state.command)?,
            env: Vec::new(),
            cwd: None,
            stdin: None,
            log_file: Some(session.join("journal.log")),
        };
        runner.spawn(&request)
    }
}

/// Read one file out of a POSIX tar archive without an external crate.
fn tar_file(bytes: &[u8], wanted: &str) -> Option<Vec<u8>> {
    let mut offset = 0usize;
    while offset + 512 <= bytes.len() {
        let header = &bytes[offset..offset + 512];
        if header.iter().all(|b| *b == 0) {
            break;
        }
        let name = std::str::from_utf8(&header[0..100])
            .ok()?
            .trim_end_matches('\0');
        let size_field = std::str::from_utf8(&header[124..136]).ok()?;
        let digits = size_field
            .trim_matches(|c| c == '\0' || c == ' ')
            .trim_start_matches('0');
        let size = usize::from_str_radix(digits, 8).unwrap_or(0);
        let start = offset + 512;
        let end = start + size;
        if end > bytes.len() {
            break;
        }
        if name == wanted || name.ends_with(&format!("/{wanted}")) {
            return Some(bytes[start..end].to_vec());
        }
        offset = start + ((size + 511) / 512) * 512;
    }
    None
}

fn human_size(bytes: u64) -> String {
    if bytes >= 1024 * 1024 {
        format!("{:.2} MB", bytes as f64 / (1024.0 * 1024.0))
    } else {
        format!("{} B", bytes)
    }
}

fn age_label(modified: std::time::SystemTime) -> String {
    let secs = modified.elapsed().unwrap_or_default().as_secs();
    if secs < 3600 {
        "just now".to_owned()
    } else if secs < 86400 {
        format!("{} hours ago", secs / 3600)
    } else if secs < 86400 * 30 {
        format!("{} days ago", secs / 86400)
    } else {
        format!("{} months ago", secs / (86400 * 30))
    }
}

/// Build one Images row from a local OCI tar (docker-save layout).
fn image_info_from_tar(path: &Path) -> Result<ImageInfo, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let manifest = tar_file(&bytes, "manifest.json").ok_or("no manifest.json")?;
    let value: serde_json::Value =
        serde_json::from_slice(&manifest).map_err(|e| format!("manifest: {e}"))?;
    let first = value
        .as_array()
        .and_then(|a| a.first())
        .ok_or("empty manifest")?;
    let full_tag = first
        .get("RepoTags")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let config = first.get("Config").and_then(|v| v.as_str()).unwrap_or("");
    let (name, tag) = match full_tag.rsplit_once(':') {
        Some((n, t)) if !t.contains('/') => (n.to_owned(), t.to_owned()),
        _ => (
            path.file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("unknown")
                .to_owned(),
            "local".to_owned(),
        ),
    };
    let id = config
        .rsplit('/')
        .next()
        .unwrap_or("")
        .trim_start_matches("sha256:")
        .chars()
        .take(12)
        .collect::<String>();
    let meta = std::fs::metadata(path).map_err(|e| format!("stat: {e}"))?;
    Ok(ImageInfo {
        name,
        tag,
        id,
        created: meta
            .modified()
            .map(age_label)
            .unwrap_or_else(|_| "unknown".to_owned()),
        size: human_size(meta.len()),
        source: path.to_string_lossy().into_owned(),
    })
}
impl GatewayBackend for GvxBackend {
    fn health(&mut self) -> BoxFuture<'_, Result<HealthSnapshot, String>> {
        Box::pin(async move {
            let out = self.runner.run_capture(&SpawnRequest {
                program: self.config.rungvx.clone(),
                args: vec!["version".to_owned()],
                env: Vec::new(),
                cwd: None,
                stdin: None,
                log_file: None,
            })?;
            let text = String::from_utf8_lossy(&out.stdout);
            let version = text.lines().next().unwrap_or("unknown").trim().to_owned();
            Ok(HealthSnapshot {
                version,
                status: "gvx".to_owned(),
            })
        })
    }

    fn list_images(&mut self) -> BoxFuture<'_, Result<Vec<ImageInfo>, String>> {
        Box::pin(async move {
            let dir = PathBuf::from(&self.config.image)
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .map(Path::to_path_buf)
                .unwrap_or_else(|| PathBuf::from("."));
            let mut out = Vec::new();
            if let Ok(rd) = std::fs::read_dir(&dir) {
                for entry in rd.flatten() {
                    let path = entry.path();
                    if !matches!(path.extension().and_then(|e| e.to_str()), Some("tar")) {
                        continue;
                    }
                    if let Ok(info) = image_info_from_tar(&path) {
                        out.push(info);
                    }
                }
            }
            out.sort_by(|a, b| a.name.cmp(&b.name));
            Ok(out)
        })
    }

    fn list(&mut self) -> BoxFuture<'_, Result<Vec<SandboxInfo>, String>> {
        Box::pin(async move {
            let mut out = Vec::new();
            for state in self.entries.values_mut() {
                let alive = state.pid.is_some_and(|pid| self.runner.is_running(pid));
                let phase = if alive { "Ready" } else { "Stopped" };
                if state.phase != phase {
                    state.phase = phase.to_owned();
                    let _ = Self::save(state);
                }
                out.push(SandboxInfo {
                    name: state.name.clone(),
                    phase: phase.to_owned(),
                    workspace: "default".to_owned(),
                    id: state.id.clone(),
                });
            }
            out.sort_by(|a, b| a.name.cmp(&b.name));
            Ok(out)
        })
    }

    fn create(&mut self, request: CreateSandboxRequest) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            if self.entries.contains_key(&request.name) {
                return Err(format!("sandbox {} already exists", request.name));
            }
            let session = self.session_dir(&request.name);
            let command = request.command_args();
            let image = if Path::new(&request.image).is_file() {
                request.image.clone()
            } else {
                String::new()
            };
            let state = SandboxState {
                id: uuid_like(&request.name),
                name: request.name,
                pid: None,
                phase: "Provisioning".to_owned(),
                command,
                session_dir: session.display().to_string(),
                image,
            };
            let pid = Self::launch(&self.config, self.runner.as_ref(), &state)?;
            let state = SandboxState {
                pid: Some(pid),
                phase: "Ready".to_owned(),
                ..state
            };
            Self::save(&state)?;
            self.entries.insert(state.name.clone(), state);
            Ok(())
        })
    }

    fn delete(&mut self, name: String) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            if let Some(state) = self.entries.remove(&name) {
                if let Some(pid) = state.pid {
                    self.runner.terminate(pid)?;
                }
                Self::remove(&state);
            }
            Ok(())
        })
    }

    fn stop(&mut self, name: String) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let state = self
                .entries
                .get_mut(&name)
                .ok_or_else(|| format!("no sandbox {name}"))?;
            if let Some(pid) = state.pid.take() {
                self.runner.terminate(pid)?;
            }
            state.phase = "Stopped".to_owned();
            Self::save(state)?;
            Ok(())
        })
    }

    fn start(&mut self, name: String) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let state = self
                .entries
                .get_mut(&name)
                .ok_or_else(|| format!("no sandbox {name}"))?;
            if state.pid.is_some() {
                return Ok(());
            }
            let pid = Self::launch(&self.config, self.runner.as_ref(), state)?;
            state.pid = Some(pid);
            state.phase = "Ready".to_owned();
            Self::save(state)?;
            Ok(())
        })
    }

    fn watch_logs(
        &mut self,
        name: String,
        events: std::sync::mpsc::Sender<crate::Event>,
    ) -> BoxFuture<'_, Result<tokio::task::JoinHandle<()>, String>> {
        Box::pin(async move {
            let path = self.session_dir(&name).join("journal.log");
            Ok(tokio::spawn(async move {
                let mut offset = 0usize;
                loop {
                    if let Ok(body) = std::fs::read(&path)
                        && body.len() > offset
                    {
                        for line in String::from_utf8_lossy(&body[offset..]).lines() {
                            let _ = events.send(crate::Event::Log {
                                name: name.clone(),
                                level: "info".to_owned(),
                                message: line.to_owned(),
                            });
                        }
                        offset = body.len();
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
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
            let state = self
                .entries
                .get(&sandbox)
                .ok_or_else(|| format!("no sandbox {sandbox}"))?;
            if state.pid.is_none() {
                return Err(format!("sandbox {sandbox} is stopped"));
            }
            // Honour the image selected when the sandbox was created; the global
            // config image is only a fallback for sandboxes with no pinned image.
            let image = if state.image.is_empty() {
                self.config.image.clone()
            } else {
                state.image.clone()
            };
            if image.is_empty() {
                return Err("GVX_IMAGE is not configured".to_owned());
            }
            if self.config.binary.is_empty() {
                return Err("GVX_BINARY is not configured".to_owned());
            }
            let dir = PathBuf::from(&session);
            std::fs::create_dir_all(&dir).map_err(|e| format!("create task session: {e}"))?;
            // Seed the session from the operator template so the workload uses
            // the configured model/api_base instead of generating defaults that
            // point at an unreachable endpoint.
            if let Some(template) = &self.config.template {
                for name in ["config.json", "prompt.md"] {
                    let from = template.join(name);
                    let to = dir.join(name);
                    std::fs::copy(&from, &to).map_err(|e| format!("seed {name}: {e}"))?;
                }
            }
            let mut env = Vec::new();
            let mut args = vec![
                "run".to_owned(),
                "-image".to_owned(),
                image,
                "-pull".to_owned(),
                "never".to_owned(),
                "-bin".to_owned(),
                self.config.binary.clone(),
                "-mount".to_owned(),
                format!("type=bind,src={},dst=/session", dir.display()),
                "-w".to_owned(),
                "/session".to_owned(),
            ];
            for key in &self.config.env_keys {
                args.push("-e".to_owned());
                args.push(key.clone());
                let value = std::env::var(key)
                    .map_err(|_| format!("{key} is not set in the environment"))?;
                env.push((key.clone(), value));
            }
            if self.config.host_ca_certs {
                args.push("-host-ca-certs".to_owned());
            }
            args.extend([
                "--".to_owned(),
                "--session".to_owned(),
                "/session".to_owned(),
                "--gateway-key".to_owned(),
                gateway_key,
            ]);
            let request = SpawnRequest {
                program: self.config.rungvx.clone(),
                args,
                env,
                cwd: None,
                stdin: Some(format!("{envelope_line}\n").into_bytes()),
                log_file: None,
            };
            let out = self.runner.run_capture(&request)?;
            let stdout = String::from_utf8_lossy(&out.stdout);
            let terminal_line = stdout.lines().next().map(str::to_owned);
            let result_head = read_head(&dir.join("log").join("result.md"))?;
            let meta_body = read_head(&dir.join(".state").join("meta.json"))?;
            let meta = if meta_body.is_empty() {
                None
            } else {
                Some(serde_json::from_str(&meta_body).map_err(|e| format!("bad meta.json: {e}"))?)
            };
            Ok(TaskRun {
                exit_code: out.exit_code,
                terminal_line,
                result_head,
                meta,
            })
        })
    }
}

fn read_head(path: &Path) -> Result<String, String> {
    if !path.exists() {
        return Ok(String::new());
    }
    let body =
        std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    Ok(body.lines().next().unwrap_or("").to_owned())
}

fn uuid_like(name: &str) -> String {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{}-{:x}", GvxBackend::safe_name(name), stamp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct FakeState {
        next_pid: u32,
        running: Vec<u32>,
        spawns: Vec<SpawnRequest>,
        captures: Vec<SpawnRequest>,
        terminated: Vec<u32>,
        capture_output: Option<ProcessOutput>,
    }

    #[derive(Clone, Default)]
    struct FakeRunner(Arc<Mutex<FakeState>>);

    impl ProcessRunner for FakeRunner {
        fn spawn(&self, request: &SpawnRequest) -> Result<u32, String> {
            let mut state = self.0.lock().unwrap();
            state.next_pid += 1;
            let pid = state.next_pid;
            state.running.push(pid);
            state.spawns.push(request.clone());
            Ok(pid)
        }
        fn is_running(&self, pid: u32) -> bool {
            self.0.lock().unwrap().running.contains(&pid)
        }
        fn terminate(&self, pid: u32) -> Result<(), String> {
            let mut state = self.0.lock().unwrap();
            state.running.retain(|value| *value != pid);
            state.terminated.push(pid);
            Ok(())
        }
        fn run_capture(&self, request: &SpawnRequest) -> Result<ProcessOutput, String> {
            let mut state = self.0.lock().unwrap();
            state.captures.push(request.clone());
            Ok(state.capture_output.clone().unwrap_or(ProcessOutput {
                exit_code: 0,
                stdout: b"rungvx 0.40\n".to_vec(),
                stderr: Vec::new(),
            }))
        }
    }

    fn config(root: &Path) -> GvxConfig {
        GvxConfig {
            rungvx: "rungvx".to_owned(),
            image: "guest.tar".to_owned(),
            binary: "/host/freehand-mbt".to_owned(),
            sessions: root.to_path_buf(),
            template: None,
            env_keys: vec!["TOKENPLUS_API_KEY".to_owned()],
            host_ca_certs: true,
        }
    }

    fn request(name: &str) -> CreateSandboxRequest {
        CreateSandboxRequest {
            name: name.to_owned(),
            image: String::new(),
            command: "sleep infinity".to_owned(),
        }
    }

    #[test]
    fn image_info_from_tar_reads_docker_save_manifest() {
        let body =
            r#"[{"Config":"blobs/sha256/abcdef1234567890","RepoTags":["demo:1.2"],"Layers":[]}]"#;
        let mut bytes = vec![0u8; 512];
        bytes[0..13].copy_from_slice(b"manifest.json");
        let size = format!("{:012o}", body.len());
        bytes[124..136].copy_from_slice(size.as_bytes());
        bytes.extend_from_slice(body.as_bytes());
        bytes.resize(bytes.len() + (512 - body.len() % 512) % 512, 0);
        bytes.extend_from_slice(&[0u8; 1024]);
        let dir = std::env::temp_dir().join(format!("fh-gvx-image-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("demo.tar");
        std::fs::write(&path, &bytes).unwrap();
        let info = image_info_from_tar(&path).unwrap();
        assert_eq!(info.name, "demo");
        assert_eq!(info.tag, "1.2");
        assert_eq!(info.id, "abcdef123456");
        assert_eq!(info.source, path.to_string_lossy());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn create_list_stop_start_delete_are_idempotent() {
        let root = std::env::temp_dir().join(format!("fh-gvx-test-{}", std::process::id()));
        let runner = FakeRunner::default();
        let state = Arc::clone(&runner.0);
        let mut backend = GvxBackend::with_runner(config(&root), Box::new(runner));
        backend.create(request("demo")).await.unwrap();
        let list = backend.list().await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].phase, "Ready");
        backend.stop("demo".to_owned()).await.unwrap();
        assert_eq!(backend.list().await.unwrap()[0].phase, "Stopped");
        backend.stop("demo".to_owned()).await.unwrap();
        backend.start("demo".to_owned()).await.unwrap();
        assert_eq!(backend.list().await.unwrap()[0].phase, "Ready");
        backend.delete("demo".to_owned()).await.unwrap();
        backend.delete("demo".to_owned()).await.unwrap();
        assert!(backend.list().await.unwrap().is_empty());
        assert_eq!(state.lock().unwrap().spawns.len(), 2);
        assert_eq!(state.lock().unwrap().terminated.len(), 2);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn task_argv_keeps_key_value_out_of_command_line() {
        let root = std::env::temp_dir().join(format!("fh-gvx-argv-{}", std::process::id()));
        let runner = FakeRunner::default();
        let state = Arc::clone(&runner.0);
        let mut backend = GvxBackend::with_runner(config(&root), Box::new(runner));
        backend.create(request("t")).await.unwrap();
        // Edition 2024 marks env mutation unsafe; this test is single-threaded.
        unsafe {
            std::env::set_var("TOKENPLUS_API_KEY", "unit-secret-value");
        }
        let out = backend
            .run_task(
                "t".to_owned(),
                root.join("task").display().to_string(),
                "pubkey".to_owned(),
                "{\"kind\":\"task\"}".to_owned(),
                "req".to_owned(),
            )
            .await
            .unwrap();
        assert_eq!(out.exit_code, 0);
        let captures = state.lock().unwrap().captures.clone();
        let task = captures.last().unwrap();
        assert!(task.args.iter().any(|a| a == "-e"));
        assert!(task.args.iter().any(|a| a == "TOKENPLUS_API_KEY"));
        assert!(!task.args.iter().any(|a| a.contains("unit-secret-value")));
        assert_eq!(task.env[0].1, "unit-secret-value");
        assert!(task.stdin.as_ref().unwrap().starts_with(b"{\"kind\""));
        unsafe {
            std::env::remove_var("TOKENPLUS_API_KEY");
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn task_uses_sandbox_image_with_global_fallback() {
        let root = std::env::temp_dir().join(format!("fh-gvx-task-image-{}", std::process::id()));
        let runner = FakeRunner::default();
        let state = Arc::clone(&runner.0);
        // No env keys: this test must not race other tests over process-wide env vars.
        let mut cfg = config(&root);
        cfg.env_keys.clear();
        let mut backend = GvxBackend::with_runner(cfg, Box::new(runner));
        std::fs::create_dir_all(&root).unwrap();

        // A sandbox created on image X must run its tasks on X, not the global Y.
        let image_x = root.join("model-x.tar");
        std::fs::write(&image_x, b"oci").unwrap();
        let mut req = request("on-x");
        req.image = image_x.display().to_string();
        backend.create(req).await.unwrap();
        backend
            .run_task(
                "on-x".to_owned(),
                root.join("task-x").display().to_string(),
                "pubkey".to_owned(),
                "{\"kind\":\"task\"}".to_owned(),
                "req".to_owned(),
            )
            .await
            .unwrap();
        let captures = state.lock().unwrap().captures.clone();
        let task = captures.last().unwrap();
        let image_arg = task
            .args
            .iter()
            .position(|a| a == "-image")
            .and_then(|i| task.args.get(i + 1))
            .expect("-image argument");
        assert_eq!(image_arg, &image_x.display().to_string());

        // With no per-sandbox image, the global config image is the fallback.
        backend.create(request("on-global")).await.unwrap();
        backend
            .run_task(
                "on-global".to_owned(),
                root.join("task-global").display().to_string(),
                "pubkey".to_owned(),
                "{\"kind\":\"task\"}".to_owned(),
                "req".to_owned(),
            )
            .await
            .unwrap();
        let captures = state.lock().unwrap().captures.clone();
        let task = captures.last().unwrap();
        let image_arg = task
            .args
            .iter()
            .position(|a| a == "-image")
            .and_then(|i| task.args.get(i + 1))
            .expect("-image argument");
        assert_eq!(image_arg, "guest.tar");

        let _ = std::fs::remove_dir_all(&root);
    }
}
