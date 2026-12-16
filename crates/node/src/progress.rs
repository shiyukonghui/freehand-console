//! Spawns the host-side freehand-mbt progress Web viewer for a finished task session.
//!
//! Configuration is explicit via environment variables:
//!   FH_PROGRESS_VIEWER_BIN  path to the host freehand-mbt executable (viewer mode)
//!   FH_PROGRESS_VIEWER_BIND optional bind address (default 127.0.0.1)
//!   FH_PROGRESS_VIEWER_HOST optional host used in the browser URL (default bind)

use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};

pub struct ProgressViewer {
    pub child: Child,
    pub url: String,
}

pub fn spawn_progress_viewer(session_dir: &Path) -> Option<ProgressViewer> {
    let bin = std::env::var("FH_PROGRESS_VIEWER_BIN").ok()?;
    if bin.trim().is_empty() || !Path::new(&bin).exists() {
        return None;
    }
    let bind = std::env::var("FH_PROGRESS_VIEWER_BIND")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "127.0.0.1".to_owned());
    let host = std::env::var("FH_PROGRESS_VIEWER_HOST")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| bind.clone());
    let listener = TcpListener::bind((bind.as_str(), 0)).ok()?;
    let port = listener.local_addr().ok()?.port();
    drop(listener);

    let mut command = Command::new(&bin);
    command
        .arg("--session")
        .arg(session_dir)
        .arg("--web")
        .arg(port.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x08000000); // CREATE_NO_WINDOW
    }
    let child = command.spawn().ok()?;
    Some(ProgressViewer {
        child,
        url: format!("http://{host}:{port}/"),
    })
}
