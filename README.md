# freehand-console

Rust + egui desktop console for the FreeHand task scheduler (M0 skeleton).

## Layout

- `crates/core` — shared types: gateway config, UI commands, actor events. No IO.
- `crates/gateway` — tokio actor owning one `OpenShellClient`, driven by a
  `HealthProbe` trait so the loop is testable offline.
- `crates/app` — eframe UI. The UI thread never runs async code.

## Build

```powershell
# aws-lc (pulled in by openshell-sdk) needs cmake on PATH.
$env:PATH = "C:\Program Files\Microsoft Visual Studio\2022\Enterprise\Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin;$env:PATH"
cargo test --workspace
cargo run -p fh-console
```

With a live gateway on the endpoint, verify the exact probe the UI uses:

```powershell
$env:OPENSHELL_GATEWAY_ENDPOINT='https://127.0.0.1:17670'
$env:OPENSHELL_GATEWAY_INSECURE='true'
cargo test -p fh-gateway sdk_probe_reads_live_gateway_version -- --ignored --nocapture
```

## Configure

| Env var | Default | Meaning |
|---|---|---|
| `OPENSHELL_GATEWAY_ENDPOINT` | `https://127.0.0.1:17670` | Gateway gRPC URL |
| `OPENSHELL_GATEWAY_INSECURE` | `true` | Skip TLS verification (dev only) |

No credentials are read or stored in M0. The window shows the gateway version
from `health()`; a failed probe is displayed as text, never logged with secrets.

## Scope

M0 only: window + tokio actor roundtrip + health. Sandbox CRUD and the FHSP
task loop come in M1/M2.
