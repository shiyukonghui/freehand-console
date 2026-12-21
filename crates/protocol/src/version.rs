use serde::{Deserialize, Serialize};
use std::fmt;

pub const SUPPORTED_TARGETS: &[&str] = &["windows-x86_64", "linux-x86_64"];

/// Strict semantic version used for communicator self-update ordering.
/// Exactly three decimal non-negative integer components without leading
/// zeros, pre-release or build suffixes. Components are bounded to i64::MAX so
/// the Rust and worldTodo implementations accept the same values.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct SemVer {
    pub major: u64,
    pub minor: u64,
    pub patch: u64,
}

impl SemVer {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let mut parts = raw.split('.');
        let major = parse_component(parts.next(), raw)?;
        let minor = parse_component(parts.next(), raw)?;
        let patch = parse_component(parts.next(), raw)?;
        if parts.next().is_some() {
            return Err(format!("invalid version: {raw}"));
        }
        Ok(Self {
            major,
            minor,
            patch,
        })
    }

    pub fn is_strictly_higher_than(&self, other: &Self) -> bool {
        self > other
    }

    pub fn as_string(&self) -> String {
        format!("{}.{}.{}", self.major, self.minor, self.patch)
    }
}

impl fmt::Display for SemVer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

fn parse_component(part: Option<&str>, raw: &str) -> Result<u64, String> {
    let part = part.ok_or_else(|| format!("invalid version: {raw}"))?;
    if part.is_empty()
        || !part.bytes().all(|b| b.is_ascii_digit())
        || (part.len() > 1 && part.starts_with('0'))
    {
        return Err(format!("invalid version: {raw}"));
    }
    let value = part
        .parse::<u64>()
        .map_err(|_| format!("invalid version: {raw}"))?;
    if value > i64::MAX as u64 {
        return Err(format!("invalid version: {raw}"));
    }
    Ok(value)
}

/// API input normalization: trim surrounding whitespace and strip one leading
/// lowercase 'v' before applying the strict parser. Stored and wire versions
/// are always the canonical `MAJOR.MINOR.PATCH` form.
pub fn normalize_version_input(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    let body = trimmed.strip_prefix('v').unwrap_or(trimmed);
    SemVer::parse(body).map(|v| v.as_string())
}

pub fn is_supported_target(target: &str) -> bool {
    SUPPORTED_TARGETS.contains(&target)
}

/// Compile-time target identifier reported in hello and update frames.
pub fn build_target() -> &'static str {
    if cfg!(all(target_os = "windows", target_arch = "x86_64")) {
        "windows-x86_64"
    } else if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        "linux-x86_64"
    } else {
        "unsupported"
    }
}

pub const fn build_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_orders_strict_versions() {
        let a = SemVer::parse("0.1.9").unwrap();
        let b = SemVer::parse("0.2.0").unwrap();
        let c = SemVer::parse("1.0.0").unwrap();
        assert!(b.is_strictly_higher_than(&a));
        assert!(c.is_strictly_higher_than(&b));
        assert!(!a.is_strictly_higher_than(&b));
        assert_eq!(SemVer::parse("10.20.30").unwrap().as_string(), "10.20.30");
        assert_eq!(normalize_version_input(" v0.2.0 ").unwrap(), "0.2.0");
    }

    #[test]
    fn rejects_malformed_versions_and_overflow() {
        for bad in [
            "",
            "v0.2.0",
            "0.2",
            "0.2.0.1",
            "01.2.0",
            "0.02.0",
            "0.2.0-rc1",
            "0.2.0+meta",
            "-1.0.0",
            " 0.2.0",
            "9223372036854775808.0.0",
            "999999999999999999999999999.0.0",
        ] {
            assert!(SemVer::parse(bad).is_err(), "accepted {bad:?}");
        }
        assert_eq!(
            SemVer::parse("9223372036854775807.0.0").unwrap().major,
            i64::MAX as u64
        );
    }

    #[test]
    fn target_validation_matches_supported_platforms() {
        assert!(is_supported_target("windows-x86_64"));
        assert!(is_supported_target("linux-x86_64"));
        assert!(!is_supported_target("darwin-arm64"));
        assert!(!is_supported_target(""));
        assert!(is_supported_target(build_target()) || build_target() == "unsupported");
    }
}
