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

/// UI -> actor. Each command produces at least one event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    RefreshHealth,
    ListSandboxes,
    CreateSandbox(CreateSandboxRequest),
    DeleteSandbox(String),
    WatchLogs(String),
    StopLogs,
    Shutdown,
}

/// actor -> UI. Error and notice strings never contain credentials.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Health { version: String, status: String },
    Sandboxes(Vec<SandboxInfo>),
    Notice(String),
    Log { name: String, level: String, message: String },
    LogEnded { name: String, reason: String },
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
    fn command_splits_into_argv() {
        let req = CreateSandboxRequest {
            name: "sb".into(),
            image: "img:1".into(),
            command: "  sleep   infinity  ".into(),
        };
        assert_eq!(req.command_args(), vec!["sleep", "infinity"]);
    }
}
