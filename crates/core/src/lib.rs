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

/// UI -> actor. One command yields at most one terminal event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    RefreshHealth,
    Shutdown,
}

/// actor -> UI. Error strings never contain credentials.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Health { version: String, status: String },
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
}
