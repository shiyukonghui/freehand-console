use fh_protocol::secret::SecretString;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, Command};
use tokio::sync::oneshot;

#[derive(Clone, Debug)]
pub struct TaskDriverConfig {
    pub rungvx: PathBuf,
    pub image: PathBuf,
    pub binary: PathBuf,
    pub effective_template: PathBuf,
    pub api_key_env: String,
    pub host_ca_certs: bool,
}

#[derive(Debug)]
pub struct TaskSpec {
    pub session_dir: PathBuf,
    pub envelope_line: String,
    pub gateway_key: String,
    pub credential: Option<SecretString>,
    pub deadline: Duration,
}

#[derive(Debug)]
pub struct RunCapture {
    pub exit_code: i32,
    pub terminal_line: Option<String>,
    pub result_head: String,
    pub meta: Option<serde_json::Value>,
    pub elapsed_ms: u64,
    pub cancelled: bool,
    pub timed_out: bool,
}

/// Build the complete child environment without touching the parent process.
/// Only an explicit OS whitelist and request-specific values are included.
pub fn child_environment(
    host: &BTreeMap<String, String>,
    request_env: &[(String, String)],
) -> Vec<(String, String)> {
    #[cfg(windows)]
    const ALLOW: &[&str] = &[
        "SystemRoot",
        "SystemDrive",
        "WINDIR",
        "TEMP",
        "TMP",
        "PATH",
        "PATHEXT",
        "COMSPEC",
        "LOCALAPPDATA",
        "USERPROFILE",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
    ];
    #[cfg(not(windows))]
    const ALLOW: &[&str] = &[
        "PATH",
        "TMPDIR",
        "TEMP",
        "TMP",
        "HOME",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
    ];
    let mut env: BTreeMap<String, String> = BTreeMap::new();
    for key in ALLOW {
        if let Some(value) = host.get(*key) {
            env.insert((*key).to_owned(), value.clone());
        }
    }
    for (key, value) in request_env {
        env.insert(key.clone(), value.clone());
    }
    env.into_iter().collect()
}

fn host_environment() -> BTreeMap<String, String> {
    std::env::vars().collect()
}

pub fn build_args(config: &TaskDriverConfig, spec: &TaskSpec) -> Vec<String> {
    let mut args = vec![
        "run".to_owned(),
        "-image".to_owned(),
        config.image.display().to_string(),
        "-pull".to_owned(),
        "never".to_owned(),
        "-bin".to_owned(),
        config.binary.display().to_string(),
        "-mount".to_owned(),
        format!("type=bind,src={},dst=/session", spec.session_dir.display()),
        "-w".to_owned(),
        "/session".to_owned(),
    ];
    if spec.credential.is_some() {
        args.push("-e".to_owned());
        args.push(config.api_key_env.clone());
    }
    if config.host_ca_certs {
        args.push("-host-ca-certs".to_owned());
    }
    args.extend([
        "--".to_owned(),
        "--session".to_owned(),
        "/session".to_owned(),
        "--gateway-key".to_owned(),
        spec.gateway_key.clone(),
    ]);
    args
}

pub async fn probe_runner(rungvx: &Path) -> Result<String, String> {
    let mut command = Command::new(rungvx);
    command.arg("version");
    command.env_clear();
    for (key, value) in child_environment(&host_environment(), &[]) {
        command.env(key, value);
    }
    let output = tokio::time::timeout(Duration::from_secs(10), command.output())
        .await
        .map_err(|_| "rungvx version probe timed out".to_owned())?
        .map_err(|error| format!("rungvx version probe failed: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "rungvx version probe exited with {:?}",
            output.status.code()
        ));
    }
    let version = String::from_utf8_lossy(&output.stdout)
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .to_owned();
    if version.is_empty() {
        return Err("rungvx version probe returned no version".to_owned());
    }
    Ok(version)
}

/// Run one task through the one-shot rungvx path. This driver never uses the
/// parent's environment for credentials and never places the key in argv.
pub async fn run_task(
    config: &TaskDriverConfig,
    spec: TaskSpec,
    cancel: oneshot::Receiver<()>,
    on_started: Option<Box<dyn FnOnce() + Send>>,
) -> Result<RunCapture, String> {
    fs::create_dir_all(&spec.session_dir).map_err(|e| format!("create task session: {e}"))?;
    for name in ["config.json", "prompt.md"] {
        let from = config.effective_template.join(name);
        let to = spec.session_dir.join(name);
        if from.exists() {
            fs::copy(&from, &to).map_err(|e| format!("seed {name}: {e}"))?;
        }
    }
    let host_state = spec.session_dir.join(".state");
    fs::create_dir_all(&host_state).map_err(|e| format!("create task state dir: {e}"))?;
    let stdout_path = host_state.join("host-stdout.log");
    let stderr_path = host_state.join("host-stderr.log");
    let stdout = fs::File::create(&stdout_path).map_err(|e| format!("create stdout log: {e}"))?;
    let stderr = fs::File::create(&stderr_path).map_err(|e| format!("create stderr log: {e}"))?;

    let request_env = match &spec.credential {
        Some(value) => vec![(config.api_key_env.clone(), value.expose().to_owned())],
        None => Vec::new(),
    };
    let mut command = Command::new(&config.rungvx);
    command.args(build_args(config, &spec));
    command.env_clear();
    for (key, value) in child_environment(&host_environment(), &request_env) {
        command.env(key, value);
    }
    command
        .current_dir(&spec.session_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr));
    let started = Instant::now();
    let mut child = command
        .spawn()
        .map_err(|error| format!("spawn rungvx: {error}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(format!("{}\n", spec.envelope_line).as_bytes())
            .await
            .map_err(|error| format!("write task stdin: {error}"))?;
        drop(stdin);
    }
    if let Some(callback) = on_started {
        callback();
    }

    let mut cancel = cancel;
    let deadline = tokio::time::sleep(spec.deadline);
    tokio::pin!(deadline);
    let (status, cancelled, timed_out) = tokio::select! {
        result = child.wait() => {
            (result.map_err(|e| format!("wait rungvx: {e}"))?, false, false)
        }
        _ = &mut cancel => {
            terminate_tree(&mut child).await;
            let status = child.wait().await.map_err(|e| format!("wait cancelled rungvx: {e}"))?;
            (status, true, false)
        }
        _ = &mut deadline => {
            terminate_tree(&mut child).await;
            let status = child.wait().await.map_err(|e| format!("wait timed-out rungvx: {e}"))?;
            (status, false, true)
        }
    };
    let elapsed_ms = started.elapsed().as_millis() as u64;
    let stdout_text = fs::read_to_string(&stdout_path).unwrap_or_default();
    let terminal_line = stdout_text
        .lines()
        .next()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned);
    let result_head = read_first_line(&spec.session_dir.join("log").join("result.md"))?;
    let meta_path = spec.session_dir.join(".state").join("meta.json");
    let meta = if meta_path.exists() {
        let body = fs::read_to_string(&meta_path).map_err(|e| format!("read meta.json: {e}"))?;
        if body.trim().is_empty() {
            None
        } else {
            Some(serde_json::from_str(&body).map_err(|e| format!("parse meta.json: {e}"))?)
        }
    } else {
        None
    };
    Ok(RunCapture {
        exit_code: status.code().unwrap_or(-1),
        terminal_line,
        result_head,
        meta,
        elapsed_ms,
        cancelled,
        timed_out,
    })
}

fn read_first_line(path: &Path) -> Result<String, String> {
    if !path.exists() {
        return Ok(String::new());
    }
    let body = fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    Ok(body.lines().next().unwrap_or("").trim().to_owned())
}

async fn terminate_tree(child: &mut Child) {
    let Some(pid) = child.id() else { return };
    #[cfg(windows)]
    {
        let _ = Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T", "/F"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
    #[cfg(not(windows))]
    {
        let _ = Command::new("kill")
            .args(["-KILL", &format!("-{pid}")])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
    let _ = child.kill().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> TaskDriverConfig {
        TaskDriverConfig {
            rungvx: PathBuf::from("rungvx"),
            image: PathBuf::from("images/a.tar"),
            binary: PathBuf::from("workload/freehand-mbt"),
            effective_template: PathBuf::from("effective"),
            api_key_env: "MODEL_KEY".into(),
            host_ca_certs: true,
        }
    }

    fn spec() -> TaskSpec {
        TaskSpec {
            session_dir: PathBuf::from("sessions/t/r"),
            envelope_line: "{}".into(),
            gateway_key: "pub".into(),
            credential: Some(SecretString::new("secret-value")),
            deadline: Duration::from_secs(30),
        }
    }

    #[test]
    fn args_contain_variable_name_but_never_secret_value() {
        let args = build_args(&config(), &spec());
        let joined = args.join(" ");
        assert!(joined.contains("-e MODEL_KEY"));
        assert!(joined.contains("--gateway-key pub"));
        assert!(!joined.contains("secret-value"));
    }

    #[test]
    fn child_env_keeps_only_whitelisted_host_values_and_request_values() {
        let host = BTreeMap::from([
            ("SystemRoot".to_owned(), "C:\\Windows".to_owned()),
            ("TEMP".to_owned(), "C:\\Temp".to_owned()),
            ("MODEL_KEY".to_owned(), "host-secret".to_owned()),
            (
                "AWS_SECRET_ACCESS_KEY".to_owned(),
                "host-cloud-secret".to_owned(),
            ),
        ]);
        let env = child_environment(&host, &[("MODEL_KEY".to_owned(), "task-only".to_owned())]);
        let map: BTreeMap<_, _> = env.into_iter().collect();
        assert_eq!(map.get("MODEL_KEY").map(String::as_str), Some("task-only"));
        assert!(!map.contains_key("AWS_SECRET_ACCESS_KEY"));
    }

    #[test]
    fn missing_credential_omits_flag_entirely() {
        let mut spec = spec();
        spec.credential = None;
        assert!(!build_args(&config(), &spec).join(" ").contains("-e "));
    }
}
