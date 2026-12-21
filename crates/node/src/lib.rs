//! Managed communicator node runtime.

/// 安装进程级 rustls 默认 CryptoProvider（ring）。
/// 工作区里 openshell/tonic 会同时启用 aws-lc-rs，rustls 自动探测会 panic；
/// 所有入口先显式选择 ring，再构造 TLS 客户端。
#[allow(deprecated)] // 工作区特性统一后必须显式固定 ring，避免双 provider 自动探测 panic
pub fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

pub mod backend;
pub mod bootstrap;
pub mod credentials;
pub mod driver;
pub mod load;
pub mod outbox;
pub mod pool;
pub mod progress;
pub mod remove;
pub mod runtime;
pub mod snapshot;
pub mod storage;
pub mod tasks;
pub mod transfer;
pub mod trust;
pub mod update;
pub mod workspace;
pub mod wss;
