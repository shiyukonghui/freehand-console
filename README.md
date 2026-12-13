# freehand-console

Rust + egui desktop console for the FreeHand task scheduler.

## Layout

- `crates/core` — shared types: gateway config, sandbox rows, UI commands, actor events. No IO.
- `crates/gateway` — tokio actor owning one `OpenShellClient`, behind a
  `GatewayBackend` trait so the loop is testable offline.
- `crates/app` — eframe UI. The UI thread never runs async code.

## Features

- Gateway health/version display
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

## Configure

| Env var | Default | Meaning |
|---|---|---|
| `OPENSHELL_GATEWAY_ENDPOINT` | `https://127.0.0.1:17670` | Gateway gRPC URL |
| `OPENSHELL_GATEWAY_INSECURE` | `true` | Skip TLS verification (dev only) |

No credentials are read or stored. Errors are shown as text; no secret is logged.

## Scope

M1 complete: health + sandbox CRUD + live logs. The FHSP task loop is M2.
