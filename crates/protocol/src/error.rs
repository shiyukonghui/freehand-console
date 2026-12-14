use std::fmt;

/// Stable protocol rejection codes. New synonyms are deliberately not added.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectCode {
    BadJson,
    MissingField,
    BadTimestamp,
    StaleTimestamp,
    ReplayedNonce,
    DuplicateTask,
    BadSignature,
    UnsupportedVersion,
    UnsupportedType,
    UnsupportedKind,
    Unauthorized,
    BadAssignSignature,
    TaskIdMismatch,
    BackendNotActive,
    BackendInUse,
    RevisionMismatch,
    RevisionRetired,
    NoCapacity,
    LeaseExpired,
    RequestIdFenced,
    TrustMismatch,
    CredentialLeak,
    PlanExpired,
    BadRemoveConfirm,
}

impl RejectCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BadJson => "bad_json",
            Self::MissingField => "missing_field",
            Self::BadTimestamp => "bad_timestamp",
            Self::StaleTimestamp => "stale_timestamp",
            Self::ReplayedNonce => "replayed_nonce",
            Self::DuplicateTask => "duplicate_task",
            Self::BadSignature => "bad_signature",
            Self::UnsupportedVersion => "unsupported_version",
            Self::UnsupportedType => "unsupported_type",
            Self::UnsupportedKind => "unsupported_kind",
            Self::Unauthorized => "unauthorized",
            Self::BadAssignSignature => "bad_assign_signature",
            Self::TaskIdMismatch => "task_id_mismatch",
            Self::BackendNotActive => "backend_not_active",
            Self::BackendInUse => "backend_in_use",
            Self::RevisionMismatch => "revision_mismatch",
            Self::RevisionRetired => "revision_retired",
            Self::NoCapacity => "no_capacity",
            Self::LeaseExpired => "lease_expired",
            Self::RequestIdFenced => "request_id_fenced",
            Self::TrustMismatch => "trust_mismatch",
            Self::CredentialLeak => "credential_leak",
            Self::PlanExpired => "plan_expired",
            Self::BadRemoveConfirm => "bad_remove_confirm",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProtocolError {
    pub code: RejectCode,
    pub detail: String,
}

impl ProtocolError {
    pub fn new(code: RejectCode, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
        }
    }
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code.as_str(), self.detail)
    }
}

impl std::error::Error for ProtocolError {}
