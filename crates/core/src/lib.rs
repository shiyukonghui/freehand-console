//! Types shared by the UI and the gateway actor. No IO, no async here.

/// Where the actor finds the gateway and how it verifies TLS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GatewayConfig {
    pub endpoint: String,
    pub insecure_skip_verify: bool,
}

impl GatewayConfig {
    pub const DEFAULT_ENDPOINT: &'static str = "https://127.0.0.1:17670";

    /// Dev defaults are intentional: the e2e gateway uses a private CA and
    /// allows anonymous users. Production wiring comes later.
    pub fn from_env() -> Self {
        Self::from_values(
            std::env::var("OPENSHELL_GATEWAY_ENDPOINT")
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| Self::DEFAULT_ENDPOINT.to_owned()),
            parse_flag(
                &std::env::var("OPENSHELL_GATEWAY_INSECURE").unwrap_or_default(),
                true,
            ),
        )
    }

    pub fn from_values(endpoint: impl Into<String>, insecure_skip_verify: bool) -> Self {
        Self {
            endpoint: endpoint.into(),
            insecure_skip_verify,
        }
    }
}

fn parse_flag(raw: &str, default: bool) -> bool {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" => default,
        "1" | "true" | "yes" | "on" => true,
        "0" | "false" | "no" | "off" => false,
        _ => default,
    }
}

/// One row in the sandbox list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxInfo {
    pub name: String,
    pub phase: String,
    pub workspace: String,
    pub id: String,
}

/// One row in the Images list. `source` is the local OCI tar used by gvx.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImageInfo {
    pub name: String,
    pub tag: String,
    pub id: String,
    pub created: String,
    pub size: String,
    pub source: String,
}

/// User input for creating a sandbox. Command is split on whitespace into argv.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateSandboxRequest {
    pub name: String,
    pub image: String,
    pub command: String,
}

impl CreateSandboxRequest {
    pub fn command_args(&self) -> Vec<String> {
        self.command.split_whitespace().map(str::to_owned).collect()
    }
}

/// Signing seed and ledger location for the scheduler side of FHSP v1.
#[derive(Clone)]
pub struct TaskSettings {
    pub seed_hex: String,
    pub ledger_dir: std::path::PathBuf,
    /// Workload binary path inside the sandbox.
    pub binary: String,
    /// Fixed session dir override; when None the scheduler uses sessions/<id>.
    pub session: Option<String>,
    /// Auto-stop a Ready sandbox after this much idle time. Zero disables it.
    pub idle_timeout_ms: u64,
}

/// Debug redacts the signing seed so a log or panic never prints private key material.
impl std::fmt::Debug for TaskSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskSettings")
            .field("seed_hex", &"<redacted>")
            .field("ledger_dir", &self.ledger_dir)
            .field("binary", &self.binary)
            .field("session", &self.session)
            .field("idle_timeout_ms", &self.idle_timeout_ms)
            .finish()
    }
}

impl TaskSettings {
    pub fn from_env() -> Self {
        Self {
            seed_hex: std::env::var("FH_TASK_SEED").unwrap_or_default(),
            ledger_dir: std::env::var("FH_TASK_LEDGER")
                .map(std::path::PathBuf::from)
                .unwrap_or_else(|_| std::path::PathBuf::from("ledger")),
            binary: std::env::var("FH_TASK_BINARY")
                .unwrap_or_else(|_| "/sandbox/freehand-mbt.exe".to_owned()),
            session: std::env::var("FH_TASK_SESSION")
                .ok()
                .filter(|s| !s.is_empty()),
            idle_timeout_ms: std::env::var("FH_IDLE_TIMEOUT_MS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
        }
    }
}

/// User input for one FHSP task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskSubmit {
    pub text: String,
    pub sandbox: String,
}

/// Verdict of a task run, after the four-way cross-check (FHSP v1 section 5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskOutcome {
    pub id: String,
    pub status: String,
    pub summary: String,
    pub detail: String,
}

/// UI -> actor. Each command produces at least one event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    RefreshHealth,
    ListSandboxes,
    ListImages,
    CreateSandbox(CreateSandboxRequest),
    DeleteSandbox(String),
    StopSandbox(String),
    StartSandbox(String),
    WatchLogs(String),
    StopLogs,
    SubmitTask(TaskSubmit),
    Shutdown,
}

/// actor -> UI. Error and notice strings never contain credentials.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Health {
        version: String,
        status: String,
    },
    Sandboxes(Vec<SandboxInfo>),
    Images(Vec<ImageInfo>),
    Notice(String),
    Log {
        name: String,
        level: String,
        message: String,
    },
    LogEnded {
        name: String,
        reason: String,
    },
    TaskStarted {
        id: String,
    },
    TaskFinished(TaskOutcome),
    Error(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_parse_with_safe_defaults() {
        assert!(parse_flag("", true));
        assert!(parse_flag("yes", true));
        assert!(!parse_flag("false", true));
        assert!(!parse_flag("0", true));
        assert!(parse_flag("true", false));
        assert!(!parse_flag("garbage", false));
    }

    #[test]
    fn config_keeps_explicit_values() {
        let c = GatewayConfig::from_values("https://gw:1", false);
        assert_eq!(c.endpoint, "https://gw:1");
        assert!(!c.insecure_skip_verify);
    }

    #[test]
    fn task_settings_default_ledger() {
        let s = TaskSettings::from_env();
        assert_eq!(s.ledger_dir, std::path::PathBuf::from("ledger"));
    }

    #[test]
    fn debug_redacts_signing_seed() {
        let settings = TaskSettings {
            seed_hex: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_owned(),
            ledger_dir: std::path::PathBuf::from("ledger"),
            binary: "/sandbox/freehand-mbt.exe".to_owned(),
            session: None,
            idle_timeout_ms: 0,
        };
        let text = format!("{:?}", settings);
        assert!(
            !text.contains("0123456789abcdef"),
            "seed leaked in Debug: {text}"
        );
        assert!(text.contains("<redacted>"));
    }

    #[test]
    fn idle_timeout_defaults_to_disabled() {
        assert_eq!(TaskSettings::from_env().idle_timeout_ms, 0);
    }

    #[test]
    fn command_splits_into_argv() {
        let req = CreateSandboxRequest {
            name: "sb".into(),
            image: "img:1".into(),
            command: "  sleep   infinity  ".into(),
        };
        assert_eq!(req.command_args(), vec!["sleep", "infinity"]);
    }
}
