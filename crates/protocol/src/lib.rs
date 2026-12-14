//! FHBP / FHTP v1 wire contract. Pure data and cryptography: no IO, no async.

pub mod canonical;
pub mod error;
pub mod frame;
pub mod manifest;
pub mod messages;
pub mod secret;
pub mod sign;

pub use canonical::{CanonicalError, canonical_json};
pub use error::{ProtocolError, RejectCode};
pub use frame::{FRESHNESS_WINDOW_MS, Frame, FrameKind, MAX_FRAME_BYTES, VERSION};
pub use secret::SecretString;
