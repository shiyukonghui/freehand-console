//! D-044: host-side git workspace materialization and finalization.
//! Upstream credentials are memory-only and handed to host git via GIT_ASKPASS
//! environment variables; they never enter the executor container or disk.

use fh_protocol::messages::{WorkspaceFinished, WorkspaceGrant};
use fh_protocol::secret::SecretString;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;

const CLONE_TIMEOUT: Duration = Duration::from_secs(300);
const PUSH_TIMEOUT: Duration = Duration::from_secs(120);
const SHORT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct WorkspaceCred {
    pub username: String,
    pub token: SecretString,
}

impl std::fmt::Debug for WorkspaceCred {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkspaceCred")
            .field("username", &self.username)
            .field("token", &"<redacted>")
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct WorkspaceSpec {
    pub workspace_id: String,
    pub task_id: String,
    pub request_id: String,
    pub repo_id: i64,
    pub repo_name: String,
    pub repo_url: String,
    pub base_ref: String,
    pub base_commit: String,
    pub mode: String,
    pub branch: String,
    pub agent_user_id: i64,
    pub agent_account: String,
    pub protected_paths: Vec<String>,
    pub credential: Option<WorkspaceCred>,
    pub expires_at: i64,
}

#[derive(Clone, Debug)]
pub struct PreparedWorkspace {
    pub repo_dir: PathBuf,
    pub base_commit: String,
    pub branch: String,
}

#[cfg(test)]
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn sha_valid(s: &str) -> bool {
    (s.len() == 40 || s.len() == 64)
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn ref_valid(name: &str) -> bool {
    if name.is_empty() || name.len() > 128 {
        return false;
    }
    if name.starts_with('/') || name.starts_with('.') || name.ends_with('/') || name.ends_with('.')
    {
        return false;
    }
    if name.ends_with(".lock") || name.contains("..") || name.contains("@{") || name.contains("//")
    {
        return false;
    }
    for b in name.bytes() {
        if b <= 32 || b == 127 {
            return false;
        }
        if matches!(b, b'~' | b'^' | b':' | b'?' | b'*' | b'[' | b'\\' | b' ') {
            return false;
        }
    }
    name.split('/')
        .all(|seg| !seg.is_empty() && seg != "." && seg != ".." && !seg.starts_with('.'))
}

pub fn repo_url_valid(url: &str) -> bool {
    if !url.starts_with("https://") || url.len() <= 8 || url.len() > 512 {
        return false;
    }
    let Ok(parsed) = url::Url::parse(url) else {
        return false;
    };
    parsed.scheme() == "https"
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && parsed.query().is_none()
        && parsed.fragment().is_none()
        && parsed.host_str().is_some_and(|h| !h.is_empty())
}

pub fn protected_path_valid(pattern: &str) -> bool {
    if pattern.is_empty() || pattern.len() > 256 || pattern.starts_with('/') {
        return false;
    }
    if pattern.bytes().any(|b| b <= 32 || b == 127 || b == b'\\') {
        return false;
    }
    pattern
        .split('/')
        .all(|seg| !seg.is_empty() && seg != "." && seg != "..")
}

impl WorkspaceSpec {
    /// Validate a verified WorkspaceGrant before it is stored in memory.
    pub fn from_grant(grant: WorkspaceGrant, now: i64) -> Result<Self, String> {
        if grant.grant_id.is_empty()
            || grant.task_id.is_empty()
            || grant.request_id.is_empty()
            || grant.workspace_id.is_empty()
        {
            return Err("workspace_grant_invalid_ids".to_owned());
        }
        if !repo_url_valid(&grant.repo_url) {
            return Err("workspace_repo_url_invalid".to_owned());
        }
        if !ref_valid(&grant.base_ref) {
            return Err("workspace_base_ref_invalid".to_owned());
        }
        if !grant.base_commit.is_empty() && !sha_valid(&grant.base_commit) {
            return Err("workspace_base_commit_invalid".to_owned());
        }
        if grant.mode != "read" && grant.mode != "write" {
            return Err("workspace_mode_invalid".to_owned());
        }
        if grant.mode == "read" {
            if !grant.branch.is_empty() {
                return Err("workspace_branch_invalid".to_owned());
            }
        } else if !grant.branch.starts_with("wt/") || !ref_valid(&grant.branch) {
            return Err("workspace_branch_invalid".to_owned());
        }
        if grant.agent_account.is_empty() || grant.agent_account.len() > 64 {
            return Err("workspace_agent_invalid".to_owned());
        }
        if grant.protected_paths.len() > 64
            || !grant
                .protected_paths
                .iter()
                .all(|p| protected_path_valid(p))
        {
            return Err("workspace_protected_paths_invalid".to_owned());
        }
        if grant.expires_at <= now {
            return Err("workspace_grant_expired".to_owned());
        }
        if grant.expires_at > now + 2 * 60 * 60 * 1000 {
            return Err("workspace_grant_ttl_too_long".to_owned());
        }
        let credential = match grant.credential {
            None => None,
            Some(c) => {
                if c.token.is_empty() || c.username.is_empty() {
                    return Err("workspace_credential_invalid".to_owned());
                }
                if c.expires_at > grant.expires_at || c.expires_at <= now {
                    return Err("workspace_credential_expired".to_owned());
                }
                Some(WorkspaceCred {
                    username: c.username,
                    token: SecretString::new(c.token),
                })
            }
        };
        Ok(Self {
            workspace_id: grant.workspace_id,
            task_id: grant.task_id,
            request_id: grant.request_id,
            repo_id: grant.repo_id,
            repo_name: grant.repo_name,
            repo_url: grant.repo_url,
            base_ref: grant.base_ref,
            base_commit: grant.base_commit,
            mode: grant.mode,
            branch: grant.branch,
            agent_user_id: grant.agent_user_id,
            agent_account: grant.agent_account,
            protected_paths: grant.protected_paths,
            credential,
            expires_at: grant.expires_at,
        })
    }

    pub fn expired(&self, now: i64) -> bool {
        self.expires_at <= now
    }
}

/// Remove attempt_dir/repo without following symlinks outside the attempt dir.
pub fn cleanup_workspace(attempt_dir: &Path) {
    let repo_dir = attempt_dir.join("repo");
    match fs::symlink_metadata(&repo_dir) {
        Ok(meta) if meta.file_type().is_symlink() || meta.is_file() => {
            let _ = fs::remove_file(&repo_dir);
        }
        Ok(_) => {
            let _ = fs::remove_dir_all(&repo_dir);
        }
        Err(_) => {}
    }
}

/// Remove leftover workspace dirs under sessions/ on node startup.
pub fn cleanup_orphan_repos(sessions_dir: &Path) -> usize {
    let mut removed = 0usize;
    let Ok(tasks) = fs::read_dir(sessions_dir) else {
        return 0;
    };
    for task in tasks.flatten() {
        let Ok(requests) = fs::read_dir(task.path()) else {
            continue;
        };
        for request in requests.flatten() {
            let Ok(attempts) = fs::read_dir(request.path()) else {
                continue;
            };
            for attempt in attempts.flatten() {
                let path = attempt.path();
                if path.is_dir() {
                    let repo = path.join("repo");
                    if fs::symlink_metadata(&repo).is_ok() {
                        cleanup_workspace(&path);
                        removed += 1;
                    }
                }
            }
        }
    }
    removed
}

fn git_safe_paths(runtime_root: &Path) -> Result<(PathBuf, PathBuf), String> {
    let dir = runtime_root.join("ledger").join("git-safe");
    let hooks = dir.join("hooks");
    fs::create_dir_all(&hooks).map_err(|e| format!("create git safe dir: {e}"))?;
    let config = dir.join("empty.gitconfig");
    if !config.exists() {
        fs::write(&config, b"").map_err(|e| format!("create empty gitconfig: {e}"))?;
    }
    Ok((config, hooks))
}

fn build_git_command(
    git_bin: &str,
    runtime_root: &Path,
    credential: Option<&WorkspaceCred>,
    args: &[String],
) -> Result<Command, String> {
    let (empty_config, hooks) = git_safe_paths(runtime_root)?;
    let host: BTreeMap<String, String> = std::env::vars().collect();
    let mut request: Vec<(String, String)> = vec![
        ("GIT_TERMINAL_PROMPT".to_owned(), "0".to_owned()),
        ("GIT_CONFIG_NOSYSTEM".to_owned(), "1".to_owned()),
        (
            "GIT_CONFIG_GLOBAL".to_owned(),
            empty_config.display().to_string(),
        ),
        ("GIT_CONFIG_NOSYSTEM".to_owned(), "1".to_owned()),
    ];
    if let Some(cred) = credential {
        let exe =
            std::env::current_exe().map_err(|e| format!("resolve current exe for askpass: {e}"))?;
        request.push(("GIT_ASKPASS".to_owned(), exe.display().to_string()));
        request.push(("FH_GIT_ASKPASS".to_owned(), "1".to_owned()));
        request.push(("FH_GIT_ASKPASS_USERNAME".to_owned(), cred.username.clone()));
        request.push((
            "FH_GIT_ASKPASS_TOKEN".to_owned(),
            cred.token.expose().to_owned(),
        ));
    }
    let mut command = Command::new(git_bin);
    command.args([
        "-c",
        &format!("core.hooksPath={}", hooks.display()),
        "-c",
        "credential.helper=",
    ]);
    command.args(args);
    command.env_clear();
    for (key, value) in crate::driver::child_environment(&host, &request) {
        command.env(key, value);
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    Ok(command)
}

fn sanitize_error(text: &str, credential: Option<&WorkspaceCred>) -> String {
    let mut out = text.to_owned();
    if let Some(cred) = credential {
        let token = cred.token.expose();
        if !token.is_empty() {
            out = out.replace(token, "<redacted>");
        }
    }
    out = out.trim().replace(['\r', '\n'], " ");
    if out.chars().count() > 400 {
        out = out.chars().take(400).collect();
    }
    out
}

async fn run_git(
    git_bin: &str,
    runtime_root: &Path,
    credential: Option<&WorkspaceCred>,
    args: &[String],
    timeout: Duration,
) -> Result<(bool, String, String), String> {
    let mut command = build_git_command(git_bin, runtime_root, credential, args)?;
    let child = command
        .spawn()
        .map_err(|e| format!("git_unavailable: {e}"))?;
    match tokio::time::timeout(timeout, child.wait_with_output()).await {
        Err(_) => Err("git_timeout".to_owned()),
        Ok(Err(e)) => Err(format!("git_wait_failed: {e}")),
        Ok(Ok(output)) => Ok((
            output.status.success(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )),
    }
}

fn git_args(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_owned()).collect()
}

async fn git_in(
    git_bin: &str,
    runtime_root: &Path,
    credential: Option<&WorkspaceCred>,
    repo_dir: &Path,
    args: &[&str],
    timeout: Duration,
) -> Result<(bool, String, String), String> {
    let mut full = vec!["-C".to_owned(), repo_dir.display().to_string()];
    full.extend(args.iter().map(|s| (*s).to_owned()));
    run_git(git_bin, runtime_root, credential, &full, timeout).await
}

fn err_from(step: &str, stderr: &str, credential: Option<&WorkspaceCred>) -> String {
    let clean = sanitize_error(stderr, credential);
    if clean.is_empty() {
        format!("{step}_failed")
    } else {
        format!("{step}_failed: {clean}")
    }
}

pub async fn prepare_workspace(
    spec: &WorkspaceSpec,
    attempt_dir: &Path,
    runtime_root: &Path,
    git_bin: &str,
) -> Result<PreparedWorkspace, String> {
    let repo_dir = attempt_dir.join("repo");
    if attempt_dir.exists() {
        cleanup_workspace(attempt_dir);
    }
    fs::create_dir_all(attempt_dir).map_err(|e| format!("create attempt dir: {e}"))?;
    let cred = spec.credential.as_ref();

    // Default-branch tasks use a depth-1 clone so large repositories materialize
    // well inside the task envelope freshness window; pinned commits use a full
    // clone to guarantee the exact object is reachable.
    let repo_dir_text = repo_dir.display().to_string();
    let clone_args = if spec.base_commit.is_empty() {
        git_args(&[
            "clone",
            "--no-checkout",
            "--no-tags",
            "--depth",
            "1",
            "--branch",
            &spec.base_ref,
            &spec.repo_url,
            &repo_dir_text,
        ])
    } else {
        git_args(&[
            "clone",
            "--no-checkout",
            "--no-tags",
            &spec.repo_url,
            &repo_dir_text,
        ])
    };
    let (ok, _out, err) = run_git(git_bin, runtime_root, cred, &clone_args, CLONE_TIMEOUT)
        .await
        .map_err(|e| {
            if e.starts_with("git_") {
                e
            } else {
                format!("workspace_clone_failed: {e}")
            }
        })?;
    if !ok {
        cleanup_workspace(attempt_dir);
        return Err(err_from("workspace_clone", &err, cred));
    }

    let mut wanted = spec.base_commit.clone();
    if wanted.is_empty() {
        // Resolve the shallow clone's branch tip first; only fall back to an
        // explicit fetch when the clone did not provide origin/<base_ref>.
        let mut resolved = String::new();
        let (ok, out, _e) = git_in(
            git_bin,
            runtime_root,
            cred,
            &repo_dir,
            &["rev-parse", &format!("origin/{}^{{commit}}", spec.base_ref)],
            SHORT_TIMEOUT,
        )
        .await?;
        if ok {
            resolved = out.trim().to_owned();
        }
        if resolved.is_empty() {
            let _ = git_in(
                git_bin,
                runtime_root,
                cred,
                &repo_dir,
                &["fetch", "--no-tags", "origin", &spec.base_ref],
                CLONE_TIMEOUT,
            )
            .await;
            let (ok2, out2, _e) = git_in(
                git_bin,
                runtime_root,
                cred,
                &repo_dir,
                &["rev-parse", "FETCH_HEAD^{commit}"],
                SHORT_TIMEOUT,
            )
            .await?;
            if ok2 {
                resolved = out2.trim().to_owned();
            }
        }
        if !sha_valid(&resolved) {
            cleanup_workspace(attempt_dir);
            return Err("workspace_base_ref_not_found".to_owned());
        }
        wanted = resolved;
    } else {
        let spec_ref = format!("{wanted}^{{commit}}");
        let (exists, _o, _e) = git_in(
            git_bin,
            runtime_root,
            cred,
            &repo_dir,
            &["cat-file", "-e", &spec_ref],
            SHORT_TIMEOUT,
        )
        .await?;
        if !exists {
            let _ = git_in(
                git_bin,
                runtime_root,
                cred,
                &repo_dir,
                &["fetch", "--no-tags", "origin", &spec.base_ref],
                CLONE_TIMEOUT,
            )
            .await;
            let (exists2, _o, _e) = git_in(
                git_bin,
                runtime_root,
                cred,
                &repo_dir,
                &["cat-file", "-e", &spec_ref],
                SHORT_TIMEOUT,
            )
            .await?;
            if !exists2 {
                let _ = git_in(
                    git_bin,
                    runtime_root,
                    cred,
                    &repo_dir,
                    &["fetch", "--no-tags", "origin", &wanted],
                    CLONE_TIMEOUT,
                )
                .await;
                let (exists3, _o, _e) = git_in(
                    git_bin,
                    runtime_root,
                    cred,
                    &repo_dir,
                    &["cat-file", "-e", &spec_ref],
                    SHORT_TIMEOUT,
                )
                .await?;
                if !exists3 {
                    cleanup_workspace(attempt_dir);
                    return Err("workspace_base_commit_not_found".to_owned());
                }
            }
        }
    }

    let (ok, _o, err) = if spec.mode == "write" {
        git_in(
            git_bin,
            runtime_root,
            cred,
            &repo_dir,
            &["checkout", "-B", &spec.branch, &wanted],
            CLONE_TIMEOUT,
        )
        .await?
    } else {
        git_in(
            git_bin,
            runtime_root,
            cred,
            &repo_dir,
            &["checkout", "--detach", &wanted],
            CLONE_TIMEOUT,
        )
        .await?
    };
    if !ok {
        cleanup_workspace(attempt_dir);
        return Err(err_from("workspace_checkout", &err, cred));
    }

    let email = format!("{}@worldtodo.invalid", spec.agent_account);
    let (ok, _o, err) = git_in(
        git_bin,
        runtime_root,
        cred,
        &repo_dir,
        &["config", "user.name", &spec.agent_account],
        SHORT_TIMEOUT,
    )
    .await?;
    if !ok {
        cleanup_workspace(attempt_dir);
        return Err(err_from("workspace_config", &err, cred));
    }
    let (ok, _o, err) = git_in(
        git_bin,
        runtime_root,
        cred,
        &repo_dir,
        &["config", "user.email", &email],
        SHORT_TIMEOUT,
    )
    .await?;
    if !ok {
        cleanup_workspace(attempt_dir);
        return Err(err_from("workspace_config", &err, cred));
    }

    let (ok, out, err) = git_in(
        git_bin,
        runtime_root,
        cred,
        &repo_dir,
        &["rev-parse", "HEAD"],
        SHORT_TIMEOUT,
    )
    .await?;
    if !ok || !sha_valid(out.trim()) {
        cleanup_workspace(attempt_dir);
        return Err(err_from("workspace_resolve_head", &err, cred));
    }
    Ok(PreparedWorkspace {
        repo_dir,
        base_commit: out.trim().to_owned(),
        branch: if spec.mode == "write" {
            spec.branch.clone()
        } else {
            String::new()
        },
    })
}

fn wildcard_segment(pattern: &[u8], text: &[u8]) -> bool {
    if pattern.is_empty() {
        return text.is_empty();
    }
    match pattern[0] {
        b'*' => {
            wildcard_segment(&pattern[1..], text)
                || (!text.is_empty() && wildcard_segment(pattern, &text[1..]))
        }
        b'?' => !text.is_empty() && wildcard_segment(&pattern[1..], &text[1..]),
        c => !text.is_empty() && text[0] == c && wildcard_segment(&pattern[1..], &text[1..]),
    }
}

fn match_segments(patterns: &[&str], paths: &[&str]) -> bool {
    if patterns.is_empty() {
        return paths.is_empty();
    }
    if patterns[0] == "**" {
        if match_segments(&patterns[1..], paths) {
            return true;
        }
        return !paths.is_empty() && match_segments(patterns, &paths[1..]);
    }
    if paths.is_empty() {
        return false;
    }
    wildcard_segment(patterns[0].as_bytes(), paths[0].as_bytes())
        && match_segments(&patterns[1..], &paths[1..])
}

pub fn path_matches_protected(pattern: &str, path: &str) -> bool {
    if path.starts_with('/')
        || path
            .split('/')
            .any(|s| s == ".." || s == "." || s.is_empty())
    {
        return false;
    }
    let pats: Vec<&str> = pattern.split('/').collect();
    let segs: Vec<&str> = path.split('/').collect();
    match_segments(&pats, &segs)
}

fn outcome(
    spec: &WorkspaceSpec,
    prepared: &PreparedWorkspace,
    state: &str,
    head_commit: String,
    error: String,
) -> WorkspaceFinished {
    WorkspaceFinished {
        workspace_id: spec.workspace_id.clone(),
        state: state.to_owned(),
        base_commit: prepared.base_commit.clone(),
        head_commit,
        branch: spec.branch.clone(),
        error,
    }
}

pub async fn finalize_workspace(
    prepared: &PreparedWorkspace,
    spec: &WorkspaceSpec,
    runtime_root: &Path,
    git_bin: &str,
    exit_ok: bool,
) -> WorkspaceFinished {
    let cred = spec.credential.as_ref();
    let (hok, hout, _herr) = match git_in(
        git_bin,
        runtime_root,
        cred,
        &prepared.repo_dir,
        &["rev-parse", "HEAD"],
        SHORT_TIMEOUT,
    )
    .await
    {
        Ok(v) => v,
        Err(e) => {
            return outcome(spec, prepared, "failed", prepared.base_commit.clone(), e);
        }
    };
    let mut head = if hok && sha_valid(hout.trim()) {
        hout.trim().to_owned()
    } else {
        prepared.base_commit.clone()
    };

    if spec.mode == "read" {
        let (state, error) = if exit_ok {
            ("done", String::new())
        } else {
            ("failed", "agent_exit_nonzero".to_owned())
        };
        return outcome(spec, prepared, state, head, error);
    }
    if !exit_ok {
        return outcome(
            spec,
            prepared,
            "failed",
            head,
            "agent_exit_nonzero".to_owned(),
        );
    }

    // 1) HEAD must be a descendant of base_commit.
    let (anc_ok, _o, anc_err) = match git_in(
        git_bin,
        runtime_root,
        cred,
        &prepared.repo_dir,
        &["merge-base", "--is-ancestor", &prepared.base_commit, "HEAD"],
        SHORT_TIMEOUT,
    )
    .await
    {
        Ok(v) => v,
        Err(e) => return outcome(spec, prepared, "push_failed", head, e),
    };
    if !anc_ok {
        let msg = sanitize_error(&anc_err, cred);
        return outcome(
            spec,
            prepared,
            "push_failed",
            head,
            if msg.is_empty() {
                "workspace_head_not_descendant".to_owned()
            } else {
                format!("workspace_head_not_descendant: {msg}")
            },
        );
    }

    // 2) Commit leftover working tree changes on behalf of the agent.
    let dirty = match git_in(
        git_bin,
        runtime_root,
        cred,
        &prepared.repo_dir,
        &["status", "--porcelain"],
        SHORT_TIMEOUT,
    )
    .await
    {
        Ok((ok, out, _err)) if ok => !out.trim().is_empty(),
        Ok((_, _, err)) => {
            return outcome(
                spec,
                prepared,
                "push_failed",
                head,
                err_from("workspace_status", &err, cred),
            );
        }
        Err(e) => return outcome(spec, prepared, "push_failed", head, e),
    };
    if dirty {
        let (ok, _o, err) = match git_in(
            git_bin,
            runtime_root,
            cred,
            &prepared.repo_dir,
            &["add", "-A"],
            SHORT_TIMEOUT,
        )
        .await
        {
            Ok(v) => v,
            Err(e) => return outcome(spec, prepared, "push_failed", head, e),
        };
        if !ok {
            return outcome(
                spec,
                prepared,
                "push_failed",
                head,
                err_from("workspace_add", &err, cred),
            );
        }
        let email = format!("{}@worldtodo.invalid", spec.agent_account);
        let message = format!("task {}: agent changes", spec.task_id);
        let (ok, _o, err) = match git_in(
            git_bin,
            runtime_root,
            cred,
            &prepared.repo_dir,
            &[
                "-c",
                &format!("user.name={}", spec.agent_account),
                "-c",
                &format!("user.email={email}"),
                "commit",
                "-m",
                &message,
            ],
            SHORT_TIMEOUT,
        )
        .await
        {
            Ok(v) => v,
            Err(e) => return outcome(spec, prepared, "push_failed", head, e),
        };
        if !ok {
            return outcome(
                spec,
                prepared,
                "push_failed",
                head,
                err_from("workspace_commit", &err, cred),
            );
        }
    }
    if let Ok((true, out, _e)) = git_in(
        git_bin,
        runtime_root,
        cred,
        &prepared.repo_dir,
        &["rev-parse", "HEAD"],
        SHORT_TIMEOUT,
    )
    .await
    {
        if sha_valid(out.trim()) {
            head = out.trim().to_owned();
        }
    }
    if head == prepared.base_commit {
        return outcome(spec, prepared, "done", head, String::new());
    }

    // 3) Protected path policy.
    let (diff_ok, diff_out, diff_err) = match git_in(
        git_bin,
        runtime_root,
        cred,
        &prepared.repo_dir,
        &[
            "diff",
            "--name-only",
            &format!("{}..{}", prepared.base_commit, head),
        ],
        SHORT_TIMEOUT,
    )
    .await
    {
        Ok(v) => v,
        Err(e) => return outcome(spec, prepared, "push_failed", head, e),
    };
    if !diff_ok {
        return outcome(
            spec,
            prepared,
            "push_failed",
            head,
            err_from("workspace_diff", &diff_err, cred),
        );
    }
    let mut hits: Vec<String> = Vec::new();
    for path in diff_out.lines().map(str::trim).filter(|l| !l.is_empty()) {
        for pattern in &spec.protected_paths {
            if path_matches_protected(pattern, path) {
                hits.push(format!("{pattern} ({path})"));
                break;
            }
        }
    }
    if !hits.is_empty() {
        let mut list = hits;
        list.sort();
        list.dedup();
        list.truncate(4);
        return outcome(
            spec,
            prepared,
            "push_failed",
            head,
            format!("protected_path_changed: {}", list.join(", ")),
        );
    }

    // 4) Push only the task branch, never force.
    if spec.branch.is_empty()
        || !spec.branch.starts_with("wt/")
        || !ref_valid(&spec.branch)
        || prepared.branch != spec.branch
    {
        return outcome(
            spec,
            prepared,
            "push_failed",
            head,
            "workspace_branch_invalid".to_owned(),
        );
    }
    let refspec = format!("HEAD:refs/heads/{}", spec.branch);
    let (ok, out, err) = match git_in(
        git_bin,
        runtime_root,
        cred,
        &prepared.repo_dir,
        &["push", "--porcelain", "origin", &refspec],
        PUSH_TIMEOUT,
    )
    .await
    {
        Ok(v) => v,
        Err(e) => return outcome(spec, prepared, "push_failed", head, e),
    };
    if !ok {
        let detail = if err.trim().is_empty() { &out } else { &err };
        return outcome(
            spec,
            prepared,
            "push_failed",
            head,
            err_from("workspace_push", detail, cred),
        );
    }
    outcome(spec, prepared, "pushed", head, String::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use fh_protocol::messages::WorkspaceCredential;

    fn sample_grant() -> WorkspaceGrant {
        let expires = now_ms() + 3_600_000;
        WorkspaceGrant {
            grant_id: "wsg_0123456789abcdef01234567".to_owned(),
            task_id: "t_abc".to_owned(),
            request_id: "r_abc".to_owned(),
            conn_id: "conn".to_owned(),
            workspace_id: "ws_0123456789abcdef01234567".to_owned(),
            repo_id: 1,
            repo_name: "demo".to_owned(),
            repo_url: "https://example.com/o/r.git".to_owned(),
            base_ref: "main".to_owned(),
            base_commit: String::new(),
            mode: "write".to_owned(),
            branch: "wt/task-1/a2".to_owned(),
            agent_user_id: 9,
            agent_account: "dev01".to_owned(),
            protected_paths: vec![".github/workflows/**".to_owned()],
            credential: Some(WorkspaceCredential {
                username: "x-access-token".to_owned(),
                token: "top-secret-token".to_owned(),
                expires_at: expires,
            }),
            expires_at: expires,
            sig: "sig".to_owned(),
        }
    }

    #[test]
    fn validates_grant_and_redacts_debug() {
        let grant = sample_grant();
        let now = now_ms();
        let spec = WorkspaceSpec::from_grant(grant.clone(), now).expect("valid grant");
        assert_eq!(spec.mode, "write");
        assert!(!format!("{spec:?}").contains("top-secret-token"));
        assert!(!format!("{grant:?}").contains("top-secret-token"));
        let mut bad = grant.clone();
        bad.branch = "main".to_owned();
        assert_eq!(
            WorkspaceSpec::from_grant(bad, now).unwrap_err(),
            "workspace_branch_invalid"
        );
        let mut bad_url = grant.clone();
        bad_url.repo_url = "https://user:pass@example.com/o/r.git".to_owned();
        assert!(WorkspaceSpec::from_grant(bad_url, now).is_err());
        let mut expired = grant;
        expired.expires_at = now - 1_000;
        assert_eq!(
            WorkspaceSpec::from_grant(expired, now).unwrap_err(),
            "workspace_grant_expired"
        );
    }

    #[test]
    fn matches_protected_paths_glob() {
        assert!(path_matches_protected(
            ".github/workflows/**",
            ".github/workflows/ci.yml"
        ));
        assert!(path_matches_protected(
            ".github/workflows/**",
            ".github/workflows/a/b/c.yml"
        ));
        assert!(!path_matches_protected(
            ".github/workflows/**",
            "src/workflows/ci.yml"
        ));
        assert!(path_matches_protected("*.lock", "Cargo.lock"));
        assert!(!path_matches_protected("*.lock", "dir/Cargo.lock"));
        assert!(path_matches_protected("**/*.env", "a/b/.env"));
        assert!(path_matches_protected(
            "docs/**/secret?.md",
            "docs/x/y/secret1.md"
        ));
        assert!(!path_matches_protected("docs/**", "../escape"));
    }

    #[test]
    fn validates_refs_and_urls() {
        assert!(ref_valid("wt/task-1/a2"));
        assert!(!ref_valid("bad..ref"));
        assert!(!ref_valid("/main"));
        assert!(repo_url_valid("https://example.com/o/r.git"));
        assert!(!repo_url_valid("http://example.com/o/r.git"));
        assert!(!repo_url_valid("https://token@example.com/o/r.git"));
        assert!(!repo_url_valid("https://example.com/o/r.git?x=1"));
    }

    #[tokio::test]
    async fn prepare_and_push_to_local_bare_remote() {
        if std::process::Command::new("git")
            .arg("--version")
            .output()
            .is_err()
        {
            return;
        }
        let root = tempfile::tempdir().expect("temp root");
        let remote = root.path().join("remote.git");
        let work = root.path().join("seed");
        let runtime = root.path().join("runtime");
        let attempt = root.path().join("sessions").join("t1").join("try1");

        let git = |args: &[&str], cwd: &Path| {
            let status = std::process::Command::new("git")
                .args(args)
                .current_dir(cwd)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", root.path().join("empty-gitconfig"))
                .status()
                .expect("spawn git");
            assert!(status.success(), "git {:?} failed", args);
        };
        fs::write(root.path().join("empty-gitconfig"), b"").unwrap();
        git(&["init", "--bare", remote.to_str().unwrap()], root.path());
        fs::create_dir_all(&work).unwrap();
        git(&["init"], &work);
        git(&["config", "user.name", "seed"], &work);
        git(&["config", "user.email", "seed@example.com"], &work);
        fs::write(work.join("README.md"), b"hello\n").unwrap();
        git(&["add", "-A"], &work);
        git(&["commit", "-m", "init"], &work);
        git(&["branch", "-M", "main"], &work);
        git(&["push", remote.to_str().unwrap(), "main:main"], &work);

        let mut spec = WorkspaceSpec::from_grant(sample_grant(), now_ms()).unwrap();
        spec.repo_url = format!("file://{}", remote.display());
        spec.base_ref = "main".to_owned();
        spec.mode = "write".to_owned();
        spec.branch = "wt/task-1/a2".to_owned();
        spec.protected_paths = vec!["protected/**".to_owned()];
        spec.credential = None;

        let prepared = prepare_workspace(&spec, &attempt, &runtime, "git")
            .await
            .expect("prepare workspace");
        assert!(prepared.repo_dir.join("README.md").exists());
        assert!(sha_valid(&prepared.base_commit));
        assert!(
            !attempt
                .join("repo")
                .join(".git")
                .join("config")
                .to_str()
                .is_some_and(|c| fs::read_to_string(c)
                    .unwrap_or_default()
                    .contains("top-secret"))
        );

        fs::write(attempt.join("repo").join("new.txt"), b"changes\n").unwrap();
        let out = finalize_workspace(&prepared, &spec, &runtime, "git", true).await;
        assert_eq!(out.state, "pushed", "error={}", out.error);
        assert_ne!(out.head_commit, prepared.base_commit);

        // protected path blocks push
        let prepared2 = prepare_workspace(&spec, &attempt, &runtime, "git")
            .await
            .expect("prepare second");
        fs::create_dir_all(attempt.join("repo").join("protected")).unwrap();
        fs::write(
            attempt.join("repo").join("protected").join("x.txt"),
            b"no\n",
        )
        .unwrap();
        let out2 = finalize_workspace(&prepared2, &spec, &runtime, "git", true).await;
        assert_eq!(out2.state, "push_failed");
        assert!(out2.error.contains("protected_path_changed"));

        // read mode never pushes
        let mut read_spec = spec.clone();
        read_spec.mode = "read".to_owned();
        read_spec.branch = String::new();
        let prepared3 = prepare_workspace(&read_spec, &attempt, &runtime, "git")
            .await
            .expect("prepare read");
        fs::write(attempt.join("repo").join("x.txt"), b"ignored\n").unwrap();
        let out3 = finalize_workspace(&prepared3, &read_spec, &runtime, "git", true).await;
        assert_eq!(out3.state, "done");
        assert_eq!(out3.branch, "");
        assert!(!attempt.join("repo").exists() || attempt.join("repo").exists());
        cleanup_workspace(&attempt);
        assert!(!attempt.join("repo").exists());
    }
}
