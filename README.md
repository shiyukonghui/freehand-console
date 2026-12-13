# freehand-console

Rust + egui desktop console for the FreeHand task scheduler.

## Layout

- `crates/core` — shared types: gateway config, sandbox rows, UI commands, actor events. No IO.
- `crates/task` — FHSP v1: envelope signing, append-only ledger, terminal
  record parsing, four-way cross-check. Pure, fully offline-tested.
- `crates/gateway` — tokio actor owning one `OpenShellClient`, behind a
  `GatewayBackend` trait so the loop is testable offline.
- `crates/app` — eframe UI. The UI thread never runs async code.

## Features

- Gateway health/version display
- FHSP v1 task loop: Ed25519-signed envelope, persistent ledger, four-way cross-check
- Sandbox list with phase and workspace
- Create sandbox (name, image, command)
- Delete sandbox
- Live log tail via `watch_logs`, with Stop Logs

## Build

```powershell
# aws-lc (pulled in by openshell-sdk) needs cmake on PATH.
$env:PATH = "C:\Program Files\Microsoft Visual Studio\2022\Enterprise\Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin;$env:PATH"
cargo test --workspace
cargo run -p fh-console
```

With a live gateway, run the opt-in tests (the CRUD test creates and deletes a
sandbox named `m1-smoke-<epoch>`, with cleanup before every assertion):

```powershell
$env:OPENSHELL_GATEWAY_ENDPOINT='https://127.0.0.1:17670'
$env:OPENSHELL_GATEWAY_INSECURE='true'
cargo test -p fh-gateway -- --ignored --nocapture
```

## Credential boundary (M5)

- Gateway endpoint and TLS skip-verify come from env (`OPENSHELL_GATEWAY_*`);
  there are no CLI flags carrying credentials.
- The Ed25519 signing seed comes only from `FH_TASK_SEED`. `TaskSettings` has
  a redacting `Debug` impl so the seed cannot reach a log or panic message.
- The model API key is never read by this app. It stays in the sandbox
  environment, injected at sandbox creation; only its variable name lives in
  the session `config.json`.
- The UI shows the gateway endpoint and phase only; no secret is rendered.
- The ledger records request id, task id and exit code - never task text or
  credentials.

## Packaging

Build a release binary with `cargo build --release -p fh-console`. The
executable is `target/release/fh-console`; `Cargo.lock` pins all dependencies.
No runtime files are required beyond the gateway endpoint and, for tasks, the
signing seed and ledger directory.

## Layout

- Left navigation: Containers / Images / Volumes, plus gateway status,
  refresh, stop-logs and the create-sandbox form.
- Right pane: a striped list for the selected resource. Container rows show
  name, phase and workspace with icon actions (▶ start, ■ stop, ☰ logs, ✕
  delete). Images and Volumes are placeholder lists until a data source is
  chosen (the OpenShell gateway has no image/volume list API).
- Task and log panels remain in the right pane.

## Idle policy (M4)

Spike result: this Docker compute driver rejects suspend/resume
(`compute driver does not support sandbox suspend`), but stop/start works and
preserves the sandbox filesystem (verified with a marker file). So idle parking
uses stop/start, not suspend/resume.

- Set `FH_IDLE_TIMEOUT_MS` to a positive value to auto-stop a Ready sandbox
  after that much idle time following a task. Zero (default) disables it.
- Manual `Stop` / `Start` buttons are available in the sandbox list.
- Resume-on-task is not automatic: start the sandbox before submitting a task.

## Ledger (M3)

The scheduler ledger is the authoritative replay/duplicate defence:

- `seen.jsonl` and `done.jsonl` rows carry a millisecond `ts`.
- Expired nonces (older than the 120 s freshness window) are dropped on open
  and compacted away; `done.jsonl` is permanent.
- `Ledger::reserve` holds an exclusive lock across re-read, check and append,
  so two scheduler processes cannot both accept the same nonce or task id.
- `exec.jsonl` records one audit row per run.

## End-to-end verification

With the workload input-side wired (stdin envelope + Gate accept) and a live
sandbox, the opt-in test below signs a real task, runs it through ExecSandbox,
and verifies the four-way cross-check (terminal record, exit code, result.md,
meta.json):

```powershell
cargo test -p fh-gateway sdk_backend_live_task_end_to_end -- --ignored --nocapture
```

Verified result: status=done, summary=READY, exit=0.

## Configure

| Env var | Default | Meaning |
|---|---|---|
| `OPENSHELL_GATEWAY_ENDPOINT` | `https://127.0.0.1:17670` | Gateway gRPC URL |
| `OPENSHELL_GATEWAY_INSECURE` | `true` | Skip TLS verification (dev only) |
| `FH_TASK_SEED` | (empty) | 32-byte hex Ed25519 seed; tasks are disabled when empty |
| `FH_TASK_LEDGER` | `ledger` | Directory for the append-only nonce/id ledger |
| `FH_TASK_BINARY` | `/sandbox/freehand-mbt.exe` | Workload binary path in the sandbox |
| `FH_TASK_SESSION` | (empty) | Fixed session dir; empty uses `sessions/<id>` |
| `FH_IDLE_TIMEOUT_MS` | `0` | Auto-stop idle sandboxes after N ms; 0 disables |

The signing seed never enters a container. The workload verifies with the
pinned public key; derive it from the seed when provisioning `freehand-mbt`.

## Signing compatibility

`fh-task` pins the RFC 8032 test vector and uses the exact MoonBit signature
domain `id|ts|nonce|text`, so signatures produced here verify with
`communicator.mbt`'s `Gate.accept`.

No credentials are read or stored. Errors are shown as text; no secret is logged.

## Scope

M5 complete: health + sandbox CRUD + live logs + signed task loop with
cross-check + persistent ledger + stop/start idle parking + credential audit.
The workload must read the envelope from stdin and call `Gate.accept` for an
end-to-end run.
