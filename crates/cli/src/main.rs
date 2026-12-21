mod config;
mod help;

use config::{
    ConsoleConfig, ExpectedFingerprints, load_root_certificate_der, normalize_fingerprint_arg,
    write_generated_config,
};
use fh_node::bootstrap::{TrustPreview, commit_trust, probe_trust_with_root};
use fh_node::runtime::{self, NodeOptions, RunOutcome};
use fh_node::snapshot::{STATUS_MAX_AGE_MS, SnapshotHealth, read_snapshot, snapshot_health};
use fh_node::storage::{
    NodeLock, RuntimePaths, atomic_write, atomic_write_json, default_runtime_dir,
};
use fh_node::trust::{
    load_connection, load_or_create_node_id, normalize_api_key, read_api_key, save_connection,
    validate_scheduler_url,
};
use serde::Serialize;
use serde_json::json;
use std::fs;
use std::io::{IsTerminal, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const EXIT_OK: i32 = 0;
const EXIT_USAGE: i32 = 2;
const EXIT_NOT_READY: i32 = 3;
const EXIT_RUNTIME: i32 = 4;
/// Exit code used after the update helper was launched. The helper waits for
/// this process to exit and release the runtime lock before replacing files.
const EXIT_UPDATE_RESTART: i32 = 75;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn usage() -> &'static str {
    help::OVERVIEW
}

fn git_askpass_main() -> Option<i32> {
    if std::env::var("FH_GIT_ASKPASS").ok().as_deref() != Some("1") {
        return None;
    }
    let prompt = std::env::args().nth(1).unwrap_or_default().to_lowercase();
    let value = if prompt.contains("username") {
        std::env::var("FH_GIT_ASKPASS_USERNAME").unwrap_or_default()
    } else {
        std::env::var("FH_GIT_ASKPASS_TOKEN").unwrap_or_default()
    };
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{value}");
    Some(EXIT_OK)
}

fn main() {
    fh_node::install_crypto_provider();
    if let Some(code) = git_askpass_main() {
        std::process::exit(code);
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    let code = run(args);
    std::process::exit(code);
}

fn run(args: Vec<String>) -> i32 {
    let Some(command) = args.first().map(String::as_str) else {
        eprint!("{}", usage());
        return EXIT_USAGE;
    };
    if command == "__apply-update" {
        if args.len() != 2 {
            return usage_error("__apply-update requires a plan path");
        }
        return match fh_node::update::run_update_helper(Path::new(&args[1])) {
            Ok(()) => EXIT_OK,
            Err(error) => fail(EXIT_RUNTIME, &error),
        };
    }
    if command == "--version" {
        if args.len() != 1 {
            return usage_error("--version does not accept arguments");
        }
        println!("fh-console {}", env!("CARGO_PKG_VERSION"));
        return EXIT_OK;
    }
    if let Some(guide) = explicit_command_help(&args) {
        print!("{guide}");
        return EXIT_OK;
    }
    let paths = RuntimePaths::new(default_runtime_dir());
    match command {
        "help" | "--help" | "-h" => help_command(&args[1..]),
        "config" => config_command(&paths, &args[1..]),
        "init" => {
            let init_args = match parse_init_args(&args[1..]) {
                Ok(value) => value,
                Err(message) => return usage_error(&message),
            };
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(error) => return fail(EXIT_RUNTIME, &format!("build runtime: {error}")),
            };
            rt.block_on(init_command(paths, init_args))
        }
        "trust" => {
            let trust_args = match parse_trust_args(&args[1..]) {
                Ok(value) => value,
                Err(message) => return usage_error(&message),
            };
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(error) => return fail(EXIT_RUNTIME, &format!("build runtime: {error}")),
            };
            rt.block_on(trust_command(paths, trust_args))
        }
        "run" => {
            let run_args = match parse_run_args(&args[1..]) {
                Ok(value) => value,
                Err(message) => return usage_error(&message),
            };
            if run_args.config.is_some() && run_args.tls_root_der.is_some() {
                return usage_error("--config and --tls-root-der cannot be used together");
            }
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(error) => return fail(EXIT_RUNTIME, &format!("build runtime: {error}")),
            };
            let self_update = !run_args.no_self_update;
            let config_path = select_run_config(&run_args, &paths);
            match config_path {
                Some(config_path) => rt.block_on(config_run_command(&config_path, self_update)),
                None => {
                    let options = match run_args.tls_root_der {
                        Some(path) => match load_root_certificate_der(Path::new(&path)) {
                            Ok(der) => NodeOptions {
                                extra_root_der: Some(der),
                                executor: None,
                                self_update,
                                update_preparer: None,
                            },
                            Err(error) => return fail(EXIT_NOT_READY, &error),
                        },
                        None => NodeOptions {
                            self_update,
                            ..NodeOptions::default()
                        },
                    };
                    let paths_for_update = paths.clone();
                    let outcome = rt.block_on(runtime::run_node_with_options(paths, options));
                    finish_run_outcome(&paths_for_update, outcome)
                }
            }
        }
        "status" => status_command(&paths, &args[1..], "status"),
        "backends" => status_command(&paths, &args[1..], "backends"),
        "executors" => status_command(&paths, &args[1..], "executors"),
        "tasks" => status_command(&paths, &args[1..], "tasks"),
        "plans" => status_command(&paths, &args[1..], "plans"),
        other => {
            eprintln!("unknown command: {other}\n");
            eprint!("{}", usage());
            EXIT_USAGE
        }
    }
}

fn help_command(args: &[String]) -> i32 {
    let parts: Vec<&str> = args.iter().map(String::as_str).collect();
    let guide = match parts.as_slice() {
        [] => Some(help::OVERVIEW),
        ["--help"] | ["-h"] => Some(help::HELP),
        [topic] => help::topic(topic),
        ["config", sub] if matches!(*sub, "set" | "show") => help::topic(if *sub == "set" {
            "config set"
        } else {
            "config show"
        }),
        _ => None,
    };
    match guide {
        Some(text) => {
            print!("{text}");
            EXIT_OK
        }
        None => {
            eprintln!(
                "error: unknown or incomplete help topic: {}",
                parts.join(" ")
            );
            eprintln!(
                "Available topics: config, config set, config show, init, trust, run, status, backends, executors, tasks, plans, help"
            );
            EXIT_USAGE
        }
    }
}

/// Support `<command> --help` and `<command> -h` without touching the
/// runtime directory or requiring an interactive terminal.
fn explicit_command_help(args: &[String]) -> Option<&'static str> {
    if args.len() < 2 || !args[1..].iter().any(|arg| arg == "--help" || arg == "-h") {
        return None;
    }
    match args[0].as_str() {
        "config" => Some(match args.get(1).map(String::as_str) {
            Some("set") => help::CONFIG_SET,
            Some("show") => help::CONFIG_SHOW,
            _ => help::CONFIG,
        }),
        "init" => Some(help::INIT),
        "trust" => Some(help::TRUST),
        "run" => Some(help::RUN),
        "status" => Some(help::STATUS),
        "backends" => Some(help::BACKENDS),
        "executors" => Some(help::EXECUTORS),
        "tasks" => Some(help::TASKS),
        "plans" => Some(help::PLANS),
        _ => None,
    }
}

fn usage_error(message: &str) -> i32 {
    eprintln!("error: {message}");
    eprintln!("Run fh-console help for usage.");
    EXIT_USAGE
}

fn fail(code: i32, message: &str) -> i32 {
    eprintln!("error: {message}");
    code
}

fn config_command(paths: &RuntimePaths, args: &[String]) -> i32 {
    match args.first().map(String::as_str) {
        Some("show") => {
            let json = args.get(1).map(String::as_str) == Some("--json");
            if args.len() > if json { 2 } else { 1 } {
                return usage_error("too many arguments for config show");
            }
            let connection = match load_connection(paths) {
                Ok(Some(connection)) => connection,
                Ok(None) => {
                    eprintln!("scheduler is not configured");
                    return EXIT_NOT_READY;
                }
                Err(error) => return fail(EXIT_NOT_READY, &error),
            };
            let key_configured = read_api_key(paths).is_ok();
            if json {
                let value = json!({
                    "scheduler_url": connection.scheduler_url,
                    "apikey_configured": key_configured,
                    "trusted": connection.trusted.as_ref().map(|t| json!({
                        "scheduler_fp": t.scheduler_fp, "task_fp": t.task_fp, "pinned_at": t.pinned_at
                    }))
                });
                println!(
                    "{}",
                    serde_json::to_string_pretty(&value).unwrap_or_default()
                );
            } else {
                println!("scheduler: {}", connection.scheduler_url);
                println!(
                    "apikey: {}",
                    if key_configured {
                        "configured"
                    } else {
                        "not configured"
                    }
                );
                match &connection.trusted {
                    Some(trusted) => println!(
                        "trust: pinned (scheduler {}, task {})",
                        trusted.scheduler_fp, trusted.task_fp
                    ),
                    None => println!("trust: not pinned (run fh-console trust)"),
                }
            }
            EXIT_OK
        }
        Some("set") => {
            let mut scheduler: Option<String> = None;
            let mut index = 1;
            while index < args.len() {
                match args[index].as_str() {
                    "--scheduler" => {
                        index += 1;
                        if index >= args.len() {
                            return usage_error("--scheduler needs a value");
                        }
                        scheduler = Some(args[index].clone());
                    }
                    other => {
                        return usage_error(&format!("unexpected config set argument: {other}"));
                    }
                }
                index += 1;
            }
            let Some(scheduler) = scheduler else {
                return usage_error("config set requires --scheduler <wss-url>");
            };
            let _lock = match NodeLock::acquire(paths) {
                Ok(lock) => lock,
                Err(error) => return fail(EXIT_RUNTIME, &error),
            };
            let key = match read_secret_from_stdin("Connection apikey (input hidden): ") {
                Ok(key) => key,
                Err(error) => return fail(EXIT_NOT_READY, &error),
            };
            match save_connection(paths, &scheduler, &key, now_ms()) {
                Ok(file) => {
                    println!("scheduler configured: {}", file.scheduler_url);
                    if file.trusted.is_none() {
                        println!("next: run fh-console trust");
                    }
                    EXIT_OK
                }
                Err(error) => fail(EXIT_NOT_READY, &error),
            }
        }
        _ => usage_error("config expects set or show"),
    }
}

fn read_secret_from_stdin(prompt: &str) -> Result<String, String> {
    let stdin = std::io::stdin();
    if stdin.is_terminal() {
        eprint!("{prompt}");
        let _ = std::io::stderr().flush();
        let _guard = EchoGuard::disable();
        let mut line = String::new();
        stdin
            .read_line(&mut line)
            .map_err(|_| "could not read apikey from stdin".to_owned())?;
        eprintln!();
        Ok(line)
    } else {
        let mut body = String::new();
        stdin
            .lock()
            .read_to_string(&mut body)
            .map_err(|_| "could not read apikey from stdin".to_owned())?;
        Ok(body)
    }
}

struct EchoGuard {
    #[cfg(windows)]
    handle: isize,
    #[cfg(windows)]
    original: u32,
    #[cfg(unix)]
    original: libc::termios,
    active: bool,
}

impl EchoGuard {
    #[cfg(windows)]
    fn disable() -> Self {
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetStdHandle(which: u32) -> isize;
            fn GetConsoleMode(handle: isize, mode: *mut u32) -> i32;
            fn SetConsoleMode(handle: isize, mode: u32) -> i32;
        }
        let handle = unsafe { GetStdHandle((-10i32) as u32) };
        let mut mode = 0u32;
        if unsafe { GetConsoleMode(handle, &mut mode) } == 0 {
            return Self {
                handle,
                original: 0,
                active: false,
            };
        }
        let original = mode;
        let next = (mode & !0x0004) | 0x0002;
        let active = unsafe { SetConsoleMode(handle, next) } != 0;
        Self {
            handle,
            original,
            active,
        }
    }

    #[cfg(unix)]
    fn disable() -> Self {
        unsafe {
            let mut term = std::mem::zeroed::<libc::termios>();
            if libc::tcgetattr(libc::STDIN_FILENO, &mut term) != 0 {
                return Self {
                    original: std::mem::zeroed(),
                    active: false,
                };
            }
            let original = term;
            let mut next = term;
            next.c_lflag &= !libc::ECHO;
            let active = libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &next) == 0;
            Self { original, active }
        }
    }
}

impl Drop for EchoGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        #[cfg(windows)]
        {
            #[link(name = "kernel32")]
            unsafe extern "system" {
                fn SetConsoleMode(handle: isize, mode: u32) -> i32;
            }
            unsafe {
                SetConsoleMode(self.handle, self.original);
            }
        }
        #[cfg(unix)]
        unsafe {
            libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &self.original);
        }
    }
}

struct TrustArgs {
    scheduler_fp: Option<String>,
    task_fp: Option<String>,
    tls_root_der: Option<String>,
}

fn parse_trust_args(args: &[String]) -> Result<TrustArgs, String> {
    let mut scheduler_fp: Option<String> = None;
    let mut task_fp: Option<String> = None;
    let mut tls_root_der: Option<String> = None;
    let mut index = 0;
    while index < args.len() {
        let flag = args[index].as_str();
        let slot = match flag {
            "--scheduler-fp" => &mut scheduler_fp,
            "--task-fp" => &mut task_fp,
            "--tls-root-der" => &mut tls_root_der,
            other => return Err(format!("unexpected trust argument: {other}")),
        };
        index += 1;
        if index >= args.len() {
            return Err(format!("{flag} needs a value"));
        }
        if slot.is_some() {
            return Err(format!("{flag} was provided more than once"));
        }
        *slot = Some(args[index].clone());
        index += 1;
    }
    match (scheduler_fp.is_some(), task_fp.is_some()) {
        (true, true) => {
            let raw_scheduler = scheduler_fp.unwrap_or_default();
            let raw_task = task_fp.unwrap_or_default();
            scheduler_fp = Some(normalize_fingerprint_arg(&raw_scheduler, "--scheduler-fp")?);
            task_fp = Some(normalize_fingerprint_arg(&raw_task, "--task-fp")?);
        }
        (false, false) => {}
        _ => return Err("--scheduler-fp and --task-fp must be provided together".to_owned()),
    }
    Ok(TrustArgs {
        scheduler_fp,
        task_fp,
        tls_root_der,
    })
}

#[derive(Debug)]
struct RunArgs {
    config: Option<String>,
    tls_root_der: Option<String>,
    no_self_update: bool,
}

fn parse_run_args(args: &[String]) -> Result<RunArgs, String> {
    let mut config = None;
    let mut tls_root_der = None;
    let mut no_self_update = false;
    let mut index = 0;
    while index < args.len() {
        let flag = args[index].as_str();
        if flag == "--no-self-update" {
            if no_self_update {
                return Err("--no-self-update was provided more than once".to_owned());
            }
            no_self_update = true;
            index += 1;
            continue;
        }
        let slot = match flag {
            "--config" => &mut config,
            "--tls-root-der" => &mut tls_root_der,
            other => return Err(format!("unexpected run argument: {other}")),
        };
        index += 1;
        if index >= args.len() {
            return Err(format!("{flag} needs a value"));
        }
        if slot.is_some() {
            return Err(format!("{flag} was provided more than once"));
        }
        *slot = Some(args[index].clone());
        index += 1;
    }
    Ok(RunArgs {
        config,
        tls_root_der,
        no_self_update,
    })
}

#[derive(Debug)]
struct InitArgs {
    scheduler: Option<String>,
    tls_root_der: Option<String>,
    node_id: Option<String>,
    scheduler_fp: Option<String>,
    task_fp: Option<String>,
}

fn parse_init_args(args: &[String]) -> Result<InitArgs, String> {
    let mut scheduler: Option<String> = None;
    let mut tls_root_der: Option<String> = None;
    let mut node_id: Option<String> = None;
    let mut scheduler_fp: Option<String> = None;
    let mut task_fp: Option<String> = None;
    let mut index = 0;
    while index < args.len() {
        let flag = args[index].as_str();
        let slot = match flag {
            "--scheduler" => &mut scheduler,
            "--tls-root-der" => &mut tls_root_der,
            "--node-id" => &mut node_id,
            "--scheduler-fp" => &mut scheduler_fp,
            "--task-fp" => &mut task_fp,
            other => return Err(format!("unexpected init argument: {other}")),
        };
        index += 1;
        if index >= args.len() {
            return Err(format!("{flag} needs a value"));
        }
        if slot.is_some() {
            return Err(format!("{flag} was provided more than once"));
        }
        *slot = Some(args[index].clone());
        index += 1;
    }
    if let Some(raw) = scheduler {
        let normalized =
            validate_scheduler_url(&raw).map_err(|error| format!("--scheduler: {error}"))?;
        scheduler = Some(normalized);
    }
    if let Some(raw) = node_id {
        let trimmed = raw.trim().to_owned();
        config::validate_node_id(&trimmed)?;
        node_id = Some(trimmed);
    }
    match (scheduler_fp.is_some(), task_fp.is_some()) {
        (true, true) => {
            let raw_scheduler = scheduler_fp.unwrap_or_default();
            let raw_task = task_fp.unwrap_or_default();
            scheduler_fp = Some(normalize_fingerprint_arg(&raw_scheduler, "--scheduler-fp")?);
            task_fp = Some(normalize_fingerprint_arg(&raw_task, "--task-fp")?);
        }
        (false, false) => {}
        _ => return Err("--scheduler-fp and --task-fp must be provided together".to_owned()),
    }
    Ok(InitArgs {
        scheduler,
        tls_root_der,
        node_id,
        scheduler_fp,
        task_fp,
    })
}

/// Pick the config used by `run`: explicit --config, or auto-discovered
/// <runtime>/console.config.json unless --tls-root-der keeps the manual flow.
fn select_run_config(run_args: &RunArgs, paths: &RuntimePaths) -> Option<PathBuf> {
    if let Some(path) = &run_args.config {
        return Some(PathBuf::from(path));
    }
    if run_args.tls_root_der.is_some() {
        return None;
    }
    let candidate = paths.root().join("console.config.json");
    if candidate.is_file() {
        Some(candidate)
    } else {
        None
    }
}

fn finish_run_outcome(paths: &RuntimePaths, outcome: Result<RunOutcome, String>) -> i32 {
    match outcome {
        Ok(RunOutcome::Stopped) => EXIT_OK,
        Ok(RunOutcome::Update(exit)) => {
            let original_args: Vec<String> = std::env::args().skip(1).collect();
            match fh_node::update::launch_update_helper(paths, &exit, original_args, 60_000) {
                Ok(()) => EXIT_UPDATE_RESTART,
                Err(error) => fail(EXIT_RUNTIME, &format!("launch update helper: {error}")),
            }
        }
        Err(error) => {
            eprintln!("node stopped: {error}");
            node_error_exit(&error)
        }
    }
}

fn node_error_exit(error: &str) -> i32 {
    if error.contains("configured") || error.contains("pinned") || error.contains("trust") {
        EXIT_NOT_READY
    } else {
        EXIT_RUNTIME
    }
}

fn verify_and_commit_trust(
    paths: &RuntimePaths,
    preview: &TrustPreview,
    expected: Option<&ExpectedFingerprints>,
    now_ms: i64,
) -> Result<(String, String, bool), String> {
    if let Some(expected) = expected {
        if preview.scheduler_fp != expected.scheduler_fp {
            return Err(format!(
                "scheduler fingerprint mismatch: expected {}, scheduler reported {}; nothing was pinned",
                expected.scheduler_fp, preview.scheduler_fp
            ));
        }
        if preview.task_fp != expected.task_fp {
            return Err(format!(
                "task fingerprint mismatch: expected {}, scheduler reported {}; nothing was pinned",
                expected.task_fp, preview.task_fp
            ));
        }
    } else if preview.connection.trusted.is_none() {
        return Err(
            "scheduler keys are not pinned and no expected fingerprints were provided; nothing was pinned"
                .to_owned(),
        );
    }
    if preview.connection.trusted.is_some() {
        return Ok((preview.scheduler_fp.clone(), preview.task_fp.clone(), true));
    }
    let trusted = commit_trust(paths, preview, now_ms)?;
    Ok((trusted.scheduler_fp, trusted.task_fp, false))
}

async fn trust_command(paths: RuntimePaths, args: TrustArgs) -> i32 {
    let non_interactive = args.scheduler_fp.is_some();
    if !non_interactive && !std::io::stdin().is_terminal() {
        return fail(
            EXIT_USAGE,
            "trust requires an interactive terminal for manual fingerprint confirmation (or pass --scheduler-fp and --task-fp)",
        );
    }
    let _lock = match NodeLock::acquire(&paths) {
        Ok(lock) => lock,
        Err(error) => return fail(EXIT_RUNTIME, &error),
    };
    let extra_root_der = match args.tls_root_der.as_deref() {
        Some(path) => match load_root_certificate_der(Path::new(path)) {
            Ok(der) => Some(der),
            Err(error) => return fail(EXIT_NOT_READY, &error),
        },
        None => None,
    };
    let preview = match probe_trust_with_root(&paths, now_ms(), extra_root_der.as_deref()).await {
        Ok(preview) => preview,
        Err(error) => return fail(EXIT_NOT_READY, &error),
    };
    if non_interactive {
        let expected = match (args.scheduler_fp.as_deref(), args.task_fp.as_deref()) {
            (Some(scheduler_fp), Some(task_fp)) => ExpectedFingerprints {
                scheduler_fp: scheduler_fp.to_owned(),
                task_fp: task_fp.to_owned(),
            },
            _ => return usage_error("--scheduler-fp and --task-fp must be provided together"),
        };
        return match verify_and_commit_trust(&paths, &preview, Some(&expected), now_ms()) {
            Ok((scheduler_fp, task_fp, true)) => {
                println!(
                    "already pinned scheduler {scheduler_fp} and task {task_fp}; fingerprints match"
                );
                EXIT_OK
            }
            Ok((scheduler_fp, task_fp, false)) => {
                println!("pinned scheduler {scheduler_fp} and task {task_fp}");
                EXIT_OK
            }
            Err(error) => fail(EXIT_NOT_READY, &error),
        };
    }
    println!("Scheduler key fingerprint: {}", preview.scheduler_fp);
    println!("Task key fingerprint:      {}", preview.task_fp);
    println!("Compare both values with the scheduler deployment before confirming.");
    if preview.connection.trusted.is_some() {
        println!("These keys are already pinned and match.");
        return EXIT_OK;
    }
    let mut scheduler_input = String::new();
    print!("Type the scheduler fingerprint to confirm: ");
    let _ = std::io::stdout().flush();
    if std::io::stdin().read_line(&mut scheduler_input).is_err()
        || scheduler_input.trim() != preview.scheduler_fp
    {
        return fail(
            EXIT_NOT_READY,
            "scheduler fingerprint did not match; nothing was pinned",
        );
    }
    let mut task_input = String::new();
    print!("Type the task fingerprint to confirm: ");
    let _ = std::io::stdout().flush();
    if std::io::stdin().read_line(&mut task_input).is_err() || task_input.trim() != preview.task_fp
    {
        return fail(
            EXIT_NOT_READY,
            "task fingerprint did not match; nothing was pinned",
        );
    }
    match commit_trust(&paths, &preview, now_ms()) {
        Ok(trusted) => {
            println!(
                "pinned scheduler {} and task {}",
                trusted.scheduler_fp, trusted.task_fp
            );
            EXIT_OK
        }
        Err(error) => fail(EXIT_NOT_READY, &error),
    }
}

#[derive(Serialize)]
struct NodeFile {
    node_id: String,
}

fn prepare_node_id(paths: &RuntimePaths, configured: Option<&str>) -> Result<(), String> {
    match configured {
        Some(node_id) => {
            if paths.node_file().exists() {
                let existing = load_or_create_node_id(paths)?;
                if existing != node_id {
                    return Err(format!(
                        "runtime {} is already bound to node_id {} but config requests {}; clear the runtime directory or use the matching node_id",
                        paths.root().display(),
                        existing,
                        node_id
                    ));
                }
                Ok(())
            } else {
                atomic_write_json(
                    &paths.node_file(),
                    &NodeFile {
                        node_id: node_id.to_owned(),
                    },
                )
            }
        }
        None => {
            let _ = load_or_create_node_id(paths)?;
            Ok(())
        }
    }
}

async fn config_run_command(config_path: &Path, self_update: bool) -> i32 {
    let config = match ConsoleConfig::load(config_path) {
        Ok(config) => config,
        Err(error) => return fail(EXIT_NOT_READY, &error),
    };
    let paths = RuntimePaths::new(config.runtime_dir.clone());
    let api_key = match config.load_api_key() {
        Ok(key) => key,
        Err(error) => return fail(EXIT_NOT_READY, &error),
    };
    let tls_root_der = match config.load_tls_root_der() {
        Ok(root) => root,
        Err(error) => return fail(EXIT_NOT_READY, &error),
    };
    let lock = match NodeLock::acquire(&paths) {
        Ok(lock) => lock,
        Err(error) => return fail(EXIT_RUNTIME, &error),
    };
    let previous = match load_connection(&paths) {
        Ok(previous) => previous,
        Err(error) => return fail(EXIT_NOT_READY, &error),
    };
    let retains_pin = previous.as_ref().is_some_and(|connection| {
        connection.scheduler_url == config.scheduler_url && connection.trusted.is_some()
    });
    if !retains_pin && config.expected.is_none() {
        return fail(
            EXIT_NOT_READY,
            "scheduler keys are not pinned for this scheduler_url and config has no expected fingerprints; set expected.scheduler_fp and expected.task_fp",
        );
    }
    if let Err(error) = prepare_node_id(&paths, config.node_id.as_deref()) {
        return fail(EXIT_NOT_READY, &error);
    }
    if let Err(error) = save_connection(&paths, &config.scheduler_url, api_key.expose(), now_ms()) {
        return fail(EXIT_NOT_READY, &error);
    }
    drop(api_key);
    let preview = match probe_trust_with_root(&paths, now_ms(), tls_root_der.as_deref()).await {
        Ok(preview) => preview,
        Err(error) => return fail(EXIT_NOT_READY, &error),
    };
    if let Err(error) =
        verify_and_commit_trust(&paths, &preview, config.expected.as_ref(), now_ms())
    {
        return fail(EXIT_NOT_READY, &error);
    }
    eprintln!(
        "fh-console: bootstrap complete for {} (runtime {})",
        config.scheduler_url,
        paths.root().display()
    );
    let options = NodeOptions {
        extra_root_der: tls_root_der,
        executor: None,
        self_update,
        update_preparer: None,
    };
    let paths_for_update = paths.clone();
    let outcome = runtime::run_node_with_options_locked(paths, options, lock).await;
    finish_run_outcome(&paths_for_update, outcome)
}

const CERT_CANDIDATE_NAMES: [&str; 8] = [
    "worldtodo-ca.pem",
    "worldtodo-ca.der",
    "worldtodo-ca.crt",
    "worldtodo-ca.cer",
    "ca.pem",
    "ca.der",
    "ca.crt",
    "ca.cer",
];

/// Path stored in the generated config for a certificate inside the runtime dir.
fn cert_relative_config_path(root: &Path, source: &Path) -> Option<String> {
    let root = fs::canonicalize(root).ok()?;
    let source = fs::canonicalize(source).ok()?;
    let relative = source.strip_prefix(&root).ok()?;
    let mut parts: Vec<String> = Vec::new();
    for component in relative.components() {
        match component {
            Component::Normal(value) => parts.push(value.to_string_lossy().into_owned()),
            _ => return None,
        }
    }
    if parts.is_empty() {
        return None;
    }
    Some(parts.join("/"))
}

fn read_init_certificate(path: &Path) -> Result<(Vec<u8>, Vec<u8>), String> {
    let bytes = fs::read(path).map_err(|error| {
        format!(
            "cannot read TLS root certificate {}: {error}",
            path.display()
        )
    })?;
    let der = load_root_certificate_der(path)?;
    Ok((bytes, der))
}

fn store_certificate_in_runtime(
    root: &Path,
    source: &Path,
    bytes: &[u8],
) -> Result<String, String> {
    let name = source
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| {
            format!(
                "TLS root certificate {} has no valid file name",
                source.display()
            )
        })?;
    atomic_write(&root.join(name), bytes)?;
    Ok(name.to_owned())
}

/// Resolve the extra TLS root certificate for `init`:
/// explicit --tls-root-der, then standard names in runtime root/certs,
/// then a single valid certificate file in runtime root/certs, then standard
/// names next to the executable or in the current working directory (copied
/// into the runtime directory so the generated config stays self-contained).
fn resolve_init_certificate(
    paths: &RuntimePaths,
    explicit: Option<&str>,
) -> Result<Option<(String, Vec<u8>)>, String> {
    if let Some(raw) = explicit {
        let path = PathBuf::from(raw);
        let (bytes, der) =
            read_init_certificate(&path).map_err(|error| format!("--tls-root-der: {error}"))?;
        let relative = match cert_relative_config_path(paths.root(), &path) {
            Some(relative) => relative,
            None => store_certificate_in_runtime(paths.root(), &path, &bytes)?,
        };
        return Ok(Some((relative, der)));
    }

    for subdir in ["", "certs"] {
        let directory = if subdir.is_empty() {
            paths.root().to_path_buf()
        } else {
            paths.root().join(subdir)
        };
        for name in CERT_CANDIDATE_NAMES {
            let candidate = directory.join(name);
            if candidate.is_file() {
                let (_, der) = read_init_certificate(&candidate)?;
                let relative = if subdir.is_empty() {
                    name.to_owned()
                } else {
                    format!("{subdir}/{name}")
                };
                return Ok(Some((relative, der)));
            }
        }
    }

    let mut found: Vec<(String, Vec<u8>)> = Vec::new();
    for subdir in ["", "certs"] {
        let directory = if subdir.is_empty() {
            paths.root().to_path_buf()
        } else {
            paths.root().join(subdir)
        };
        let entries = match fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(format!("read {}: {error}", directory.display()));
            }
        };
        let mut files: Vec<PathBuf> = entries
            .filter_map(|entry| entry.ok().map(|value| value.path()))
            .collect();
        files.sort();
        for candidate in files {
            if !candidate.is_file() {
                continue;
            }
            let extension = candidate
                .extension()
                .and_then(|value| value.to_str())
                .map(str::to_ascii_lowercase)
                .unwrap_or_default();
            if !matches!(extension.as_str(), "pem" | "der" | "crt" | "cer") {
                continue;
            }
            if let Ok((_, der)) = read_init_certificate(&candidate) {
                let name = candidate
                    .file_name()
                    .and_then(|value| value.to_str())
                    .map(str::to_owned)
                    .ok_or_else(|| {
                        format!(
                            "TLS root certificate {} has no valid file name",
                            candidate.display()
                        )
                    })?;
                let relative = if subdir.is_empty() {
                    name
                } else {
                    format!("{subdir}/{name}")
                };
                if !found.iter().any(|(existing, _)| existing == &relative) {
                    found.push((relative, der));
                }
            }
        }
    }
    match found.len() {
        0 => {}
        1 => {
            if let Some(entry) = found.pop() {
                return Ok(Some(entry));
            }
        }
        _ => {
            let names: Vec<String> = found.into_iter().map(|(name, _)| name).collect();
            return Err(format!(
                "multiple TLS root certificates found in {}: {}; pass --tls-root-der <path> to choose one",
                paths.root().display(),
                names.join(", ")
            ));
        }
    }

    let mut fallback_dirs: Vec<PathBuf> = Vec::new();
    if let Ok(exe) = std::env::current_exe()
        && let Some(parent) = exe.parent()
    {
        fallback_dirs.push(parent.to_path_buf());
    }
    if let Ok(cwd) = std::env::current_dir() {
        fallback_dirs.push(cwd);
    }
    let mut seen: Vec<PathBuf> = Vec::new();
    let root_canon = fs::canonicalize(paths.root()).ok();
    for directory in fallback_dirs {
        if let Ok(canon) = fs::canonicalize(&directory) {
            if seen.contains(&canon) {
                continue;
            }
            seen.push(canon.clone());
            if root_canon.as_ref() == Some(&canon) {
                continue;
            }
        }
        for name in CERT_CANDIDATE_NAMES {
            let candidate = directory.join(name);
            if candidate.is_file() {
                let (bytes, der) = read_init_certificate(&candidate)?;
                let relative = store_certificate_in_runtime(paths.root(), &candidate, &bytes)?;
                return Ok(Some((relative, der)));
            }
        }
    }
    Ok(None)
}

fn clear_init_old_configuration(paths: &RuntimePaths) -> Result<(), String> {
    for path in [
        paths.connection_file(),
        paths.apikey_file(),
        paths.node_file(),
        paths.root().join("console.config.json"),
    ] {
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(format!("remove {}: {error}", path.display())),
        }
    }
    Ok(())
}

fn cleanup_failed_init(paths: &RuntimePaths) {
    for path in [
        paths.connection_file(),
        paths.apikey_file(),
        paths.node_file(),
        paths.root().join("console.config.json"),
    ] {
        let _ = fs::remove_file(path);
    }
}

fn prompt_scheduler_url() -> Result<String, String> {
    eprint!("Scheduler WSS URL: ");
    let _ = std::io::stderr().flush();
    let mut line = String::new();
    std::io::stdin()
        .read_line(&mut line)
        .map_err(|_| "could not read scheduler URL from stdin".to_owned())?;
    let value = line.trim();
    if value.is_empty() {
        return Err("scheduler URL is empty".to_owned());
    }
    validate_scheduler_url(value).map_err(|error| format!("scheduler_url: {error}"))
}

async fn init_command(paths: RuntimePaths, args: InitArgs) -> i32 {
    let _lock = match NodeLock::acquire(&paths) {
        Ok(lock) => lock,
        Err(error) => return fail(EXIT_RUNTIME, &error),
    };
    let scheduler_url = match args.scheduler {
        Some(value) => value,
        None => {
            if !std::io::stdin().is_terminal() {
                return fail(
                    EXIT_USAGE,
                    "init requires --scheduler <wss-url> when stdin is not an interactive terminal",
                );
            }
            match prompt_scheduler_url() {
                Ok(value) => value,
                Err(error) => return fail(EXIT_NOT_READY, &error),
            }
        }
    };
    let certificate = match resolve_init_certificate(&paths, args.tls_root_der.as_deref()) {
        Ok(value) => value,
        Err(error) => return fail(EXIT_NOT_READY, &error),
    };
    let raw_key = match read_secret_from_stdin("Connection apikey (input hidden): ") {
        Ok(value) => value,
        Err(error) => return fail(EXIT_NOT_READY, &error),
    };
    let api_key = match normalize_api_key(&raw_key) {
        Ok(value) => value,
        Err(error) => return fail(EXIT_NOT_READY, &error),
    };
    if let Err(error) = clear_init_old_configuration(&paths) {
        return fail(EXIT_RUNTIME, &error);
    }
    if let Err(error) = prepare_node_id(&paths, args.node_id.as_deref()) {
        cleanup_failed_init(&paths);
        return fail(EXIT_NOT_READY, &error);
    }
    let node_id = match load_or_create_node_id(&paths) {
        Ok(value) => value,
        Err(error) => {
            cleanup_failed_init(&paths);
            return fail(EXIT_NOT_READY, &error);
        }
    };
    if let Err(error) = save_connection(&paths, &scheduler_url, api_key.expose(), now_ms()) {
        cleanup_failed_init(&paths);
        return fail(EXIT_NOT_READY, &error);
    }
    drop(api_key);
    println!(
        "cleared old runtime configuration in {}",
        paths.root().display()
    );
    match &certificate {
        Some((relative, _)) => println!(
            "TLS root certificate: {}",
            paths.root().join(relative).display()
        ),
        None => println!("TLS root certificate: none found; using system trust store"),
    }
    let extra_root_der = certificate.as_ref().map(|(_, der)| der.as_slice());
    let preview = match probe_trust_with_root(&paths, now_ms(), extra_root_der).await {
        Ok(preview) => preview,
        Err(error) => {
            cleanup_failed_init(&paths);
            return fail(EXIT_NOT_READY, &error);
        }
    };
    let expected = match (&args.scheduler_fp, &args.task_fp) {
        (Some(scheduler_fp), Some(task_fp)) => Some(ExpectedFingerprints {
            scheduler_fp: scheduler_fp.clone(),
            task_fp: task_fp.clone(),
        }),
        _ => None,
    };
    let (scheduler_fp, task_fp) = if let Some(expected) = &expected {
        match verify_and_commit_trust(&paths, &preview, Some(expected), now_ms()) {
            Ok((scheduler_fp, task_fp, _)) => (scheduler_fp, task_fp),
            Err(error) => {
                cleanup_failed_init(&paths);
                return fail(EXIT_NOT_READY, &error);
            }
        }
    } else {
        match commit_trust(&paths, &preview, now_ms()) {
            Ok(trusted) => (trusted.scheduler_fp, trusted.task_fp),
            Err(error) => {
                cleanup_failed_init(&paths);
                return fail(EXIT_NOT_READY, &error);
            }
        }
    };
    let expected_written = ExpectedFingerprints {
        scheduler_fp: scheduler_fp.clone(),
        task_fp: task_fp.clone(),
    };
    let config_path = paths.root().join("console.config.json");
    let tls_relative = certificate.as_ref().map(|(relative, _)| relative.as_str());
    if let Err(error) = write_generated_config(
        &config_path,
        &scheduler_url,
        &node_id,
        "trust/conn_apikey",
        tls_relative,
        &expected_written,
    ) {
        cleanup_failed_init(&paths);
        return fail(EXIT_RUNTIME, &error);
    }
    println!("Scheduler key fingerprint: {scheduler_fp}");
    println!("Task key fingerprint:      {task_fp}");
    if expected.is_none() {
        println!(
            "No expected fingerprints supplied; pinned the first-connect keys into the generated config (TOFU)."
        );
    }
    println!("scheduler configured: {scheduler_url}");
    println!("node_id: {node_id}");
    println!("config written: {}", config_path.display());
    println!("next: run fh-console run");
    EXIT_OK
}

fn status_command(paths: &RuntimePaths, args: &[String], kind: &str) -> i32 {
    let json = args.first().map(String::as_str) == Some("--json");
    if args.len() > if json { 1 } else { 0 } {
        return usage_error("unexpected arguments for status query");
    }
    let snapshot = match read_snapshot(paths) {
        Ok(Some(snapshot)) => snapshot,
        Ok(None) => {
            eprintln!("node is not running (no status snapshot)");
            return EXIT_NOT_READY;
        }
        Err(error) => return fail(EXIT_NOT_READY, &error),
    };
    let now = now_ms();
    if let SnapshotHealth::Stale { age_ms } = snapshot_health(&snapshot, now, STATUS_MAX_AGE_MS) {
        eprintln!(
            "status snapshot is stale ({} ms old); node may not be running",
            age_ms
        );
        return EXIT_NOT_READY;
    }
    if json {
        let value = match kind {
            "backends" => json!({"active": snapshot.active, "revisions": snapshot.revisions}),
            "executors" => json!({"slots": snapshot.slots}),
            "tasks" => json!({"tasks": snapshot.tasks}),
            "plans" => json!({"plans": snapshot.plans}),
            _ => return print_json_status(&snapshot),
        };
        println!(
            "{}",
            serde_json::to_string_pretty(&value).unwrap_or_default()
        );
        return EXIT_OK;
    }
    match kind {
        "status" => print_status_text(&snapshot),
        "backends" => print_backends_text(&snapshot),
        "executors" => print_executors_text(&snapshot),
        "tasks" => print_tasks_text(&snapshot),
        "plans" => print_plans_text(&snapshot),
        _ => {}
    }
    EXIT_OK
}

fn print_json_status(snapshot: &fh_node::snapshot::StatusSnapshot) -> i32 {
    println!(
        "{}",
        serde_json::to_string_pretty(snapshot).unwrap_or_default()
    );
    EXIT_OK
}

fn print_status_text(s: &fh_node::snapshot::StatusSnapshot) {
    println!("node: {} (pid {})", s.node_id, s.pid);
    println!(
        "connection: {}{}",
        s.connection.state,
        s.connection
            .detail
            .as_ref()
            .map(|d| format!(" ({d})"))
            .unwrap_or_default()
    );
    if let Some(active) = &s.active {
        println!(
            "active backend: {} revision {} [{}]",
            active.backend_id, active.revision, active.lease_state
        );
    } else {
        println!("active backend: none");
    }
    println!(
        "lease expires at: {}",
        s.lease_expires_at
            .map(|v| v.to_string())
            .unwrap_or_else(|| "none".into())
    );
    println!(
        "slots: {}, tasks: {}, plans: {}, pending outbox: {}",
        s.slots.len(),
        s.tasks.len(),
        s.plans.len(),
        s.pending_outbox
    );
    match &s.load {
        Some(load) => println!(
            "load: cpu={}% memory={}% (used {} bytes / total {} bytes)",
            load.cpu_percent, load.memory_percent, load.memory_used_bytes, load.memory_total_bytes
        ),
        None => println!("load: unavailable"),
    }
    println!(
        "update: available={} state={} progress={}/{} reason={}",
        if s.update.available_version.is_empty() {
            "none"
        } else {
            &s.update.available_version
        },
        s.update.state,
        s.update.bytes_downloaded,
        s.update.size_bytes,
        if s.update.reason.is_empty() {
            "-"
        } else {
            &s.update.reason
        }
    );
    if let Some(error) = &s.last_error {
        println!("last error: {error}");
    }
}

fn print_backends_text(s: &fh_node::snapshot::StatusSnapshot) {
    for r in &s.revisions {
        println!(
            "{}:{}  state={} retired={} health={} bytes={}",
            r.backend_id,
            r.revision,
            r.state,
            r.retired,
            r.health.as_deref().unwrap_or("-"),
            r.bytes_on_disk
        );
    }
}

fn print_executors_text(s: &fh_node::snapshot::StatusSnapshot) {
    for slot in &s.slots {
        println!(
            "{}  {}:{}  state={} task={}",
            slot.slot_id,
            slot.backend_id,
            slot.revision,
            slot.state,
            slot.task_id.as_deref().unwrap_or("-")
        );
    }
}

fn print_tasks_text(s: &fh_node::snapshot::StatusSnapshot) {
    for task in &s.tasks {
        println!(
            "{}  request={}  state={} slot={}{}",
            task.task_id,
            task.request_id,
            task.state,
            task.slot_id.as_deref().unwrap_or("-"),
            task.detail
                .as_ref()
                .filter(|d| !d.is_empty())
                .map(|d| format!(" detail={d}"))
                .unwrap_or_default()
        );
    }
}

fn print_plans_text(s: &fh_node::snapshot::StatusSnapshot) {
    for plan in &s.plans {
        println!(
            "{}  {}:{}  state={} execute_at={} bytes_estimate={}",
            plan.plan_id,
            plan.backend_id,
            plan.revision,
            plan.state,
            plan.execute_at_ms
                .map(|v| v.to_string())
                .unwrap_or_else(|| "-".into()),
            plan.bytes_estimate
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fh_protocol::messages::HelloAck;
    use fh_protocol::sign::{fingerprint, signing_public_key_hex};

    fn test_ack() -> HelloAck {
        HelloAck {
            session_id: "s".into(),
            conn_id: "c".into(),
            scheduler_pub: signing_public_key_hex(&"11".repeat(32)).unwrap(),
            task_pub: signing_public_key_hex(&"22".repeat(32)).unwrap(),
            model: serde_json::Value::Null,
            backend_policy: serde_json::Value::Null,
            server_ts: 1,
        }
    }

    #[test]
    fn trust_and_run_argument_parsing() {
        let parsed = parse_trust_args(&[
            "--scheduler-fp".into(),
            "0123456789ABCDEF".into(),
            "--task-fp".into(),
            "fedcba9876543210".into(),
        ])
        .unwrap();
        assert_eq!(parsed.scheduler_fp.as_deref(), Some("0123456789abcdef"));
        assert_eq!(parsed.task_fp.as_deref(), Some("fedcba9876543210"));
        assert!(parse_trust_args(&["--scheduler-fp".into()]).is_err());
        assert!(
            parse_trust_args(&[
                "--scheduler-fp".into(),
                "short".into(),
                "--task-fp".into(),
                "fedcba9876543210".into()
            ])
            .is_err()
        );
        let parsed_run =
            parse_run_args(&["--config".into(), "console.config.json".into()]).unwrap();
        assert_eq!(parsed_run.config.as_deref(), Some("console.config.json"));
        assert!(parsed_run.tls_root_der.is_none());
        assert!(!parsed_run.no_self_update);
        let disabled = parse_run_args(&["--no-self-update".into()]).unwrap();
        assert!(disabled.no_self_update);
        assert_eq!(
            parse_run_args(&["--no-self-update".into(), "--no-self-update".into()]).unwrap_err(),
            "--no-self-update was provided more than once"
        );
        assert!(parse_run_args(&["--config".into()]).is_err());
        assert!(parse_run_args(&["--bogus".into()]).is_err());
        assert_eq!(run(vec!["--version".into()]), EXIT_OK);
    }

    #[test]
    fn noninteractive_trust_pins_on_match_and_refuses_mismatch_without_writing_pin() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        let lock = NodeLock::acquire(&paths).unwrap();
        let connection = save_connection(&paths, "wss://one.example/ws", "key-one", 1).unwrap();
        let ack = test_ack();
        let scheduler_fp = fingerprint(&ack.scheduler_pub).unwrap();
        let task_fp = fingerprint(&ack.task_pub).unwrap();
        let preview = TrustPreview {
            connection,
            ack,
            scheduler_fp: scheduler_fp.clone(),
            task_fp: task_fp.clone(),
        };
        let wrong = ExpectedFingerprints {
            scheduler_fp: "0000000000000000".into(),
            task_fp: task_fp.clone(),
        };
        let error = verify_and_commit_trust(&paths, &preview, Some(&wrong), 2).unwrap_err();
        assert!(error.contains("mismatch"));
        assert!(load_connection(&paths).unwrap().unwrap().trusted.is_none());

        let no_expected = verify_and_commit_trust(&paths, &preview, None, 2).unwrap_err();
        assert!(no_expected.contains("no expected fingerprints"));
        assert!(load_connection(&paths).unwrap().unwrap().trusted.is_none());

        let expected = ExpectedFingerprints {
            scheduler_fp: scheduler_fp.clone(),
            task_fp: task_fp.clone(),
        };
        let (scheduler, task, already) =
            verify_and_commit_trust(&paths, &preview, Some(&expected), 3).unwrap();
        assert_eq!(scheduler, scheduler_fp);
        assert_eq!(task, task_fp);
        assert!(!already);
        let stored = load_connection(&paths).unwrap().unwrap();
        assert!(stored.trusted.is_some());

        let preview_again = TrustPreview {
            connection: stored,
            ack: preview.ack.clone(),
            scheduler_fp: scheduler_fp.clone(),
            task_fp: task_fp.clone(),
        };
        let (_, _, already_again) =
            verify_and_commit_trust(&paths, &preview_again, Some(&expected), 4).unwrap();
        assert!(already_again);
        drop(lock);
    }

    #[test]
    fn help_and_unknown_commands_have_stable_exit_codes() {
        assert_eq!(run(vec!["help".into()]), EXIT_OK);
        assert_eq!(run(vec!["not-a-command".into()]), EXIT_USAGE);
        assert_eq!(run(vec!["config".into(), "set".into()]), EXIT_USAGE);
        assert_eq!(
            run(vec![
                "config".into(),
                "set".into(),
                "--api-key".into(),
                "x".into()
            ]),
            EXIT_USAGE
        );
    }

    #[test]
    fn status_queries_reject_extra_arguments() {
        assert_eq!(
            run(vec!["status".into(), "--json".into(), "extra".into()]),
            EXIT_USAGE
        );
    }

    #[test]
    fn help_supports_topics_and_command_flags() {
        assert_eq!(
            run(vec!["help".into(), "config".into(), "set".into()]),
            EXIT_OK
        );
        assert_eq!(
            run(vec!["help".into(), "config".into(), "show".into()]),
            EXIT_OK
        );
        assert_eq!(run(vec!["help".into(), "init".into()]), EXIT_OK);
        assert_eq!(run(vec!["help".into(), "trust".into()]), EXIT_OK);
        assert_eq!(run(vec!["help".into(), "run".into()]), EXIT_OK);
        assert_eq!(run(vec!["help".into(), "status".into()]), EXIT_OK);
        assert_eq!(run(vec!["help".into(), "help".into()]), EXIT_OK);
        assert_eq!(run(vec!["init".into(), "--help".into()]), EXIT_OK);
        assert_eq!(run(vec!["trust".into(), "--help".into()]), EXIT_OK);
        assert_eq!(
            run(vec!["config".into(), "set".into(), "--help".into()]),
            EXIT_OK
        );
        assert_eq!(
            run(vec!["config".into(), "show".into(), "-h".into()]),
            EXIT_OK
        );
        assert_eq!(run(vec!["run".into(), "--help".into()]), EXIT_OK);
        assert_eq!(run(vec!["status".into(), "--help".into()]), EXIT_OK);
        assert_eq!(run(vec!["tasks".into(), "--help".into()]), EXIT_OK);
        assert_eq!(run(vec!["help".into(), "--help".into()]), EXIT_OK);
    }

    #[test]
    fn unknown_or_overlong_help_topics_are_usage_errors() {
        assert_eq!(
            run(vec!["help".into(), "does-not-exist".into()]),
            EXIT_USAGE
        );
        assert_eq!(
            run(vec![
                "help".into(),
                "config".into(),
                "set".into(),
                "extra".into()
            ]),
            EXIT_USAGE
        );
        assert_eq!(
            run(vec!["config".into(), "bogus".into(), "--help".into()]),
            EXIT_OK
        );
    }

    #[test]
    fn init_argument_parsing_normalizes_and_rejects() {
        let parsed = parse_init_args(&[
            "--scheduler".into(),
            "wss://Scheduler.Example:18443/scheduler/ws/".into(),
            "--node-id".into(),
            "  edge-1  ".into(),
            "--tls-root-der".into(),
            "C:\\certs\\ca.pem".into(),
            "--scheduler-fp".into(),
            "0123456789ABCDEF".into(),
            "--task-fp".into(),
            "FEDCBA9876543210".into(),
        ])
        .unwrap();
        assert_eq!(
            parsed.scheduler.as_deref(),
            Some("wss://scheduler.example:18443/scheduler/ws")
        );
        assert_eq!(parsed.node_id.as_deref(), Some("edge-1"));
        assert_eq!(parsed.scheduler_fp.as_deref(), Some("0123456789abcdef"));
        assert_eq!(parsed.task_fp.as_deref(), Some("fedcba9876543210"));
        assert_eq!(parsed.tls_root_der.as_deref(), Some("C:\\certs\\ca.pem"));
        assert!(parse_init_args(&[]).unwrap().scheduler.is_none());
        assert!(parse_init_args(&["--scheduler".into(), "ws://x/ws".into()]).is_err());
        assert!(parse_init_args(&["--scheduler".into()]).is_err());
        assert!(parse_init_args(&["--bogus".into()]).is_err());
        assert!(parse_init_args(&["--scheduler-fp".into(), "0123456789abcdef".into()]).is_err());
        assert!(
            parse_init_args(&[
                "--scheduler-fp".into(),
                "0123456789abcdef".into(),
                "--task-fp".into(),
                "short".into()
            ])
            .is_err()
        );
        assert!(parse_init_args(&["--node-id".into(), "bad id".into()]).is_err());
        assert!(
            parse_init_args(&[
                "--scheduler".into(),
                "wss://x/ws".into(),
                "--scheduler".into(),
                "wss://y/ws".into()
            ])
            .is_err()
        );
    }

    #[test]
    fn run_auto_loads_generated_config_but_keeps_explicit_modes() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        let manual = parse_run_args(&[]).unwrap();
        assert!(select_run_config(&manual, &paths).is_none());
        let generated = paths.root().join("console.config.json");
        fs::write(&generated, b"{}").unwrap();
        assert_eq!(select_run_config(&manual, &paths), Some(generated.clone()));
        let explicit = parse_run_args(&["--config".into(), "other.json".into()]).unwrap();
        assert_eq!(
            select_run_config(&explicit, &paths),
            Some(PathBuf::from("other.json"))
        );
        let legacy = parse_run_args(&["--tls-root-der".into(), "ca.pem".into()]).unwrap();
        assert!(select_run_config(&legacy, &paths).is_none());
    }

    fn fake_cert_pem() -> String {
        use base64::Engine as _;
        let mut der = vec![0x30, 40];
        der.extend(std::iter::repeat_n(0x01u8, 40));
        format!(
            "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
            base64::engine::general_purpose::STANDARD.encode(&der)
        )
    }

    #[test]
    fn init_certificate_discovery_orders_and_copies() {
        let pem = fake_cert_pem();
        // Single arbitrary valid certificate in runtime root.
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        fs::write(paths.root().join("my-root.crt"), &pem).unwrap();
        let (relative, der) = resolve_init_certificate(&paths, None).unwrap().unwrap();
        assert_eq!(relative, "my-root.crt");
        assert!(!der.is_empty());

        // Standard name preferred over arbitrary cert in root.
        fs::write(paths.root().join("worldtodo-ca.pem"), &pem).unwrap();
        let (relative, _) = resolve_init_certificate(&paths, None).unwrap().unwrap();
        assert_eq!(relative, "worldtodo-ca.pem");

        // certs/ directory standard name.
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        fs::create_dir_all(paths.root().join("certs")).unwrap();
        fs::write(paths.root().join("certs").join("ca.der"), fake_cert_pem()).unwrap();
        let (relative, _) = resolve_init_certificate(&paths, None).unwrap().unwrap();
        assert_eq!(relative, "certs/ca.der");

        // Multiple valid certificates are ambiguous without --tls-root-der.
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        fs::write(paths.root().join("a.crt"), &pem).unwrap();
        fs::write(paths.root().join("b.der"), &pem).unwrap();
        let error = resolve_init_certificate(&paths, None).unwrap_err();
        assert!(error.contains("multiple TLS root certificates"));
        assert!(error.contains("a.crt"));
        assert!(error.contains("b.der"));

        // Explicit external certificate is copied into the runtime root.
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path().join("rt"));
        paths.ensure_layout().unwrap();
        let external = dir.path().join("downloaded-ca.pem");
        fs::write(&external, &pem).unwrap();
        let (relative, _) = resolve_init_certificate(&paths, Some(external.to_str().unwrap()))
            .unwrap()
            .unwrap();
        assert_eq!(relative, "downloaded-ca.pem");
        assert!(paths.root().join("downloaded-ca.pem").is_file());
    }

    #[test]
    fn clear_init_old_configuration_keeps_certificates_and_state() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        for path in [
            paths.connection_file(),
            paths.apikey_file(),
            paths.node_file(),
            paths.root().join("console.config.json"),
        ] {
            fs::write(&path, b"old").unwrap();
        }
        fs::write(paths.root().join("worldtodo-ca.pem"), b"cert").unwrap();
        fs::write(paths.root().join("status.json"), b"status").unwrap();
        fs::write(paths.ledger_dir().join("tasks.json"), b"tasks").unwrap();
        clear_init_old_configuration(&paths).unwrap();
        assert!(!paths.connection_file().exists());
        assert!(!paths.apikey_file().exists());
        assert!(!paths.node_file().exists());
        assert!(!paths.root().join("console.config.json").exists());
        assert!(paths.root().join("worldtodo-ca.pem").is_file());
        assert!(paths.status_file().is_file());
        assert!(paths.ledger_dir().join("tasks.json").is_file());
    }
}
