use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Component, Path, PathBuf};

/// Resolve the runtime directory from FH_RUNTIME_DIR or the user profile.
pub fn default_runtime_dir() -> PathBuf {
    if let Ok(value) = std::env::var("FH_RUNTIME_DIR")
        && !value.trim().is_empty()
    {
        return PathBuf::from(value);
    }
    if cfg!(windows)
        && let Ok(local) = std::env::var("LOCALAPPDATA")
        && !local.is_empty()
    {
        return PathBuf::from(local).join("FreeHand").join("console");
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.is_empty()
    {
        return PathBuf::from(home).join(".local/share/freehand-console");
    }
    PathBuf::from(".freehand-console")
}

#[derive(Clone, Debug)]
pub struct RuntimePaths {
    root: PathBuf,
}

impl RuntimePaths {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn trust_dir(&self) -> PathBuf {
        self.root.join("trust")
    }

    pub fn connection_file(&self) -> PathBuf {
        self.trust_dir().join("connection.json")
    }

    pub fn apikey_file(&self) -> PathBuf {
        self.trust_dir().join("conn_apikey")
    }

    pub fn node_file(&self) -> PathBuf {
        self.trust_dir().join("node.json")
    }

    pub fn backend_dir(&self) -> PathBuf {
        self.root.join("backend")
    }

    pub fn ledger_dir(&self) -> PathBuf {
        self.root.join("ledger")
    }

    pub fn sessions_dir(&self) -> PathBuf {
        self.root.join("sessions")
    }

    pub fn status_file(&self) -> PathBuf {
        self.root.join("status.json")
    }

    pub fn update_dir(&self) -> PathBuf {
        self.root.join("update")
    }

    pub fn unacked_dir(&self) -> PathBuf {
        self.ledger_dir().join("unacked")
    }

    pub fn ensure_layout(&self) -> Result<(), String> {
        for dir in [
            self.trust_dir(),
            self.backend_dir(),
            self.backend_dir().join("revisions"),
            self.backend_dir().join("staging"),
            self.ledger_dir(),
            self.unacked_dir(),
            self.sessions_dir(),
            self.update_dir(),
            self.update_dir().join("staging"),
            self.update_dir().join("helper"),
        ] {
            fs::create_dir_all(&dir)
                .map_err(|error| format!("create {}: {error}", dir.display()))?;
        }
        Ok(())
    }
}

/// Exclusive per-runtime lock. std's advisory file lock is released by the OS
/// if the process dies, so no stale lock file can block a restart.
pub struct NodeLock {
    _file: File,
    path: PathBuf,
}

impl NodeLock {
    pub fn acquire(paths: &RuntimePaths) -> Result<Self, String> {
        paths.ensure_layout()?;
        let path = paths.root().join(".lock");
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| format!("create lock dir: {error}"))?;
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .map_err(|error| format!("open lock file: {error}"))?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file, path }),
            Err(std::fs::TryLockError::WouldBlock) => Err(format!(
                "runtime {} is already locked by another node or bootstrap command",
                paths.root().display()
            )),
            Err(std::fs::TryLockError::Error(error)) => Err(format!("lock runtime: {error}")),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Write a complete file next to its destination, fsync it, then replace the
/// destination. On Windows std::fs::rename uses MoveFileExW(REPLACE_EXISTING).
pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("{} has no parent", path.display()))?;
    fs::create_dir_all(parent).map_err(|error| format!("create {}: {error}", parent.display()))?;
    let mut nonce = [0u8; 8];
    getrandom::fill(&mut nonce).map_err(|error| format!("random temp suffix: {error}"))?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| format!("{} has no file name", path.display()))?;
    let temp = parent.join(format!(
        ".{file_name}.{}.{}.tmp",
        std::process::id(),
        hex::encode(nonce)
    ));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)
            .map_err(|error| format!("create {}: {error}", temp.display()))?;
        file.write_all(bytes)
            .map_err(|error| format!("write {}: {error}", temp.display()))?;
        file.sync_all()
            .map_err(|error| format!("sync {}: {error}", temp.display()))?;
        drop(file);
        fs::rename(&temp, path).map_err(|error| format!("replace {}: {error}", path.display()))?;
        sync_dir(parent);
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

pub fn atomic_write_json<T: serde::Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let bytes = serde_json::to_vec_pretty(value).map_err(|error| format!("encode: {error}"))?;
    atomic_write(path, &bytes)
}

pub fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Option<T>, String> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|error| format!("decode {}: {error}", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("read {}: {error}", path.display())),
    }
}

#[cfg(unix)]
fn sync_dir(path: &Path) {
    if let Ok(dir) = File::open(path) {
        let _ = dir.sync_all();
    }
}

#[cfg(not(unix))]
fn sync_dir(_path: &Path) {}

/// Validate a manifest-derived relative path and return the joined path only
/// if every component stays under root. Symlink checks are performed by
/// callers when they touch the filesystem.
pub fn safe_join(root: &Path, relative: &str) -> Result<PathBuf, String> {
    if relative.is_empty() || relative.contains('\\') || relative.contains(':') {
        return Err("unsafe relative path".to_owned());
    }
    let mut out = root.to_path_buf();
    for component in Path::new(relative).components() {
        match component {
            Component::Normal(part) => out.push(part),
            _ => return Err("path escapes its root".to_owned()),
        }
    }
    if out == root {
        return Err("empty relative path".to_owned());
    }
    Ok(out)
}

/// Size of regular files under a directory, without following symlinks.
pub fn directory_bytes(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if kind.is_symlink() {
            continue;
        }
        if kind.is_dir() {
            total = total.saturating_add(directory_bytes(&entry.path()));
        } else if kind.is_file() {
            total = total.saturating_add(entry.metadata().map(|m| m.len()).unwrap_or(0));
        }
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_is_exclusive_and_released_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        let first = NodeLock::acquire(&paths).unwrap();
        assert!(NodeLock::acquire(&paths).is_err());
        drop(first);
        NodeLock::acquire(&paths).unwrap();
    }

    #[test]
    fn atomic_write_replaces_without_leaving_temp_files() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("state.json");
        atomic_write(&target, b"one").unwrap();
        atomic_write(&target, b"two").unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"two");
        let leftovers: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty());
    }

    #[test]
    fn safe_join_rejects_traversal_and_absolute_paths() {
        let root = Path::new("root");
        assert_eq!(safe_join(root, "a/b").unwrap(), root.join("a").join("b"));
        for bad in ["../a", "/a", "a/../../b", "C:a", "a\\b", ""] {
            assert!(safe_join(root, bad).is_err(), "accepted {bad}");
        }
    }

    #[test]
    fn directory_size_counts_nested_regular_files() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("a")).unwrap();
        fs::write(dir.path().join("a").join("x"), b"1234").unwrap();
        assert_eq!(directory_bytes(dir.path()), 4);
    }
}
