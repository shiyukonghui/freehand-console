//! Real-rungvx verification of the gvx-only backend. Run with:
//!   GVX_E2E=1 GVX_RUNGVX=<rungvx.exe> GVX_IMAGE=<oci-tar> GVX_SESSION_DIR=<dir> \
//!   cargo test -p fh-gateway --test gvx_real -- --ignored --nocapture

use fh_core::CreateSandboxRequest;
use fh_gateway::GatewayBackend;
use fh_gateway::gvx::{GvxBackend, GvxConfig};
use std::path::PathBuf;

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

#[tokio::test]
#[ignore = "requires GVX_E2E=1, GVX_RUNGVX, GVX_IMAGE and GVX_SESSION_DIR"]
async fn gvx_only_create_list_stop_start_delete_with_real_rungvx() {
    if env("GVX_E2E").as_deref() != Some("1") {
        eprintln!("skip: GVX_E2E not set");
        return;
    }
    let (Some(rungvx), Some(image), Some(session_root)) =
        (env("GVX_RUNGVX"), env("GVX_IMAGE"), env("GVX_SESSION_DIR"))
    else {
        panic!("GVX_RUNGVX, GVX_IMAGE and GVX_SESSION_DIR are required");
    };
    let sessions = PathBuf::from(session_root).join(format!("fh-e2e-{}", std::process::id()));
    let config = GvxConfig {
        rungvx,
        image: image.clone(),
        binary: String::new(),
        sessions: sessions.clone(),
        template: None,
        env_keys: Vec::new(),
        host_ca_certs: false,
    };
    let mut backend = GvxBackend::new(config);

    let images = backend.list_images().await.expect("list_images");
    assert!(
        !images.is_empty(),
        "no OCI tars discovered next to GVX_IMAGE"
    );
    assert!(
        images.iter().any(|i| i.source == image),
        "configured tar missing from list"
    );
    assert!(
        images
            .iter()
            .any(|i| i.name == "fmbprobe" && i.tag == "latest"),
        "manifest not parsed"
    );
    eprintln!("IMAGES {:?}", images);

    let health = backend.health().await.expect("health");
    assert!(
        health.version.contains("rungvx"),
        "unexpected version {}",
        health.version
    );
    eprintln!("HEALTH {}", health.version);

    let name = "fh-gvx-cli-e2e";
    let request = CreateSandboxRequest {
        name: name.to_owned(),
        image: String::new(),
        command: "sleep infinity".to_owned(),
    };
    backend.create(request.clone()).await.expect("create");
    backend
        .create(request)
        .await
        .expect_err("duplicate create must fail");
    let listed = backend.list().await.expect("list");
    assert_eq!(listed.len(), 1, "expected one sandbox, got {listed:?}");
    assert_eq!(listed[0].name, name);
    assert_eq!(listed[0].phase, "Ready");
    eprintln!("LIST {:?}", listed);

    backend.stop(name.to_owned()).await.expect("stop");
    assert_eq!(backend.list().await.expect("list")[0].phase, "Stopped");
    backend.start(name.to_owned()).await.expect("start");
    assert_eq!(backend.list().await.expect("list")[0].phase, "Ready");
    backend.delete(name.to_owned()).await.expect("delete");
    backend
        .delete(name.to_owned())
        .await
        .expect("delete is idempotent");
    assert!(backend.list().await.expect("list").is_empty());
    let _ = std::fs::remove_dir_all(&sessions);
    eprintln!("GVX_ONLY_CREATE_LIST_DELETE_OK");
}

/// Execute one real signed FHSP envelope through the gvx-only backend and
/// verify the four-way READY terminal state (no model API in the test itself;
/// the workload needs TOKENPLUS_API_KEY in the process environment).
#[tokio::test]
#[ignore = "requires GVX_E2E=1, GVX_BINARY, GVX_E2E_ENVELOPE, GVX_E2E_GATEWAY_KEY, TOKENPLUS_API_KEY"]
async fn gvx_only_run_task_reaches_ready_with_real_signed_envelope() {
    if env("GVX_E2E").as_deref() != Some("1") {
        eprintln!("skip: GVX_E2E not set");
        return;
    }
    let (Some(rungvx), Some(image), Some(binary), Some(session_root), Some(gateway_key)) = (
        env("GVX_RUNGVX"),
        env("GVX_IMAGE"),
        env("GVX_BINARY"),
        env("GVX_SESSION_DIR"),
        env("GVX_E2E_GATEWAY_KEY"),
    ) else {
        panic!("GVX_RUNGVX, GVX_IMAGE, GVX_BINARY, GVX_SESSION_DIR and gateway key required");
    };
    let envelope = if let Some(path) = env("GVX_E2E_ENVELOPE_FILE") {
        std::fs::read_to_string(&path)
            .expect("read envelope file")
            .trim()
            .to_owned()
    } else {
        env("GVX_E2E_ENVELOPE").expect("envelope or envelope file required")
    };
    if env("TOKENPLUS_API_KEY").is_none() {
        panic!("TOKENPLUS_API_KEY must be set in the process environment");
    }
    let sessions = PathBuf::from(session_root).join(format!("fh-e2e-task-{}", std::process::id()));
    let config = GvxConfig {
        rungvx,
        image,
        binary,
        sessions: sessions.clone(),
        template: env("GVX_TEMPLATE").map(PathBuf::from),
        env_keys: vec!["TOKENPLUS_API_KEY".to_owned()],
        host_ca_certs: true,
    };
    let mut backend = GvxBackend::new(config);
    let sandbox = "fh-gvx-task-e2e".to_owned();
    backend
        .create(CreateSandboxRequest {
            name: sandbox.clone(),
            image: String::new(),
            command: "sleep infinity".to_owned(),
        })
        .await
        .expect("create");

    let task_session = sessions.join("task-run").display().to_string();
    let run = backend
        .run_task(
            sandbox.clone(),
            task_session.clone(),
            gateway_key,
            envelope,
            "gvx-e2e-request".to_owned(),
        )
        .await
        .expect("run_task");
    eprintln!(
        "RUN exit={} has_terminal={} result_head={:?}",
        run.exit_code,
        run.terminal_line.is_some(),
        run.result_head
    );
    let terminal = run.terminal_line.clone().expect("terminal line");
    eprintln!("TERMINAL {terminal}");
    eprintln!("RESULT_HEAD {}", run.result_head);
    let record = fh_task::TerminalRecord::parse(&terminal).expect("parse terminal record");
    assert_eq!(record.kind, "result", "unexpected record {record:?}");
    assert_eq!(record.status.as_deref(), Some("done"));
    assert_eq!(record.summary.as_deref(), Some("READY"));
    assert_eq!(run.exit_code, 0);
    assert_eq!(run.result_head.trim(), "# done");
    let meta = run.meta.as_ref().expect("meta.json");
    assert_eq!(meta.get("status").and_then(|v| v.as_str()), Some("done"));
    assert_eq!(meta.get("model_calls").and_then(|v| v.as_u64()), Some(1));

    // The four-way cross-check: terminal record, exit code, result.md and
    // meta.json must all agree (FHSP v1 section 5).
    let expected_id = record.id.clone().unwrap_or_default();
    fh_task::crosscheck(&fh_task::Crosscheck {
        record: &record,
        exit_code: run.exit_code,
        result_head: &run.result_head,
        meta: run.meta.as_ref(),
        expected_id: &expected_id,
    })
    .expect("four-way crosscheck");
    eprintln!("GVX_ONLY_RUN_TASK_READY_OK id={expected_id}");

    backend.delete(sandbox).await.expect("delete");
    let _ = std::fs::remove_dir_all(&sessions);
}
