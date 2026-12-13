//! Tokio actor owning the single OpenShell client. The UI never touches async.

use fh_core::{Command, Event, GatewayConfig};
use openshell_sdk::{ClientConfig, OpenShellClient};
use std::future::Future;
use std::pin::Pin;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::JoinHandle;

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The only async capability the actor needs. A trait so the loop is testable
/// without a gateway, a network, or a model API.
pub trait HealthProbe: Send {
    fn probe(&mut self) -> BoxFuture<'_, Result<HealthSnapshot, String>>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthSnapshot {
    pub version: String,
    pub status: String,
}

/// Connects lazily: all async work stays on the actor thread.
pub struct SdkProbe {
    config: GatewayConfig,
    client: Option<OpenShellClient>,
}

impl SdkProbe {
    pub fn new(config: GatewayConfig) -> Self {
        Self {
            config,
            client: None,
        }
    }

    async fn client(&mut self) -> Result<&OpenShellClient, String> {
        if self.client.is_none() {
            let mut config = ClientConfig::new(self.config.endpoint.clone());
            config.insecure_skip_verify = self.config.insecure_skip_verify;
            self.client = Some(
                OpenShellClient::connect(config)
                    .await
                    .map_err(|e| format!("connect failed: {e}"))?,
            );
        }
        Ok(self.client.as_ref().expect("client just connected"))
    }
}

impl HealthProbe for SdkProbe {
    fn probe(&mut self) -> BoxFuture<'_, Result<HealthSnapshot, String>> {
        Box::pin(async move {
            let health = self
                .client()
                .await?
                .health()
                .await
                .map_err(|e| format!("health failed: {e}"))?;
            Ok(HealthSnapshot {
                version: health.version,
                status: format!("{:?}", health.status),
            })
        })
    }
}

/// Handle held by the UI. Dropping it stops the actor thread.
pub struct GatewayHandle {
    commands: tokio::sync::mpsc::UnboundedSender<Command>,
    events: Receiver<Event>,
    thread: Option<JoinHandle<()>>,
}

impl GatewayHandle {
    pub fn start(config: GatewayConfig) -> Self {
        let (commands, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        let (evt_tx, events) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build tokio runtime");
            runtime.block_on(run_actor(SdkProbe::new(config), cmd_rx, evt_tx));
        });
        Self {
            commands,
            events,
            thread: Some(thread),
        }
    }

    /// Never blocks the UI thread. Unbounded so Shutdown always gets through.
    pub fn post(&self, cmd: Command) {
        let _ = self.commands.send(cmd);
    }

    /// Drain every pending event. Returns true when the UI should repaint.
    pub fn drain(&self, mut apply: impl FnMut(Event)) -> bool {
        let mut changed = false;
        while let Ok(event) = self.events.try_recv() {
            apply(event);
            changed = true;
        }
        changed
    }

    pub fn shutdown(&mut self) {
        self.post(Command::Shutdown);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for GatewayHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

pub async fn run_actor<P: HealthProbe>(
    mut probe: P,
    mut commands: tokio::sync::mpsc::UnboundedReceiver<Command>,
    events: Sender<Event>,
) {
    // Initial probe so the window opens on a real version, not a placeholder.
    emit(&events, &mut probe).await;
    while let Some(command) = commands.recv().await {
        match command {
            Command::RefreshHealth => emit(&events, &mut probe).await,
            Command::Shutdown => break,
        }
    }
}

async fn emit<P: HealthProbe>(events: &Sender<Event>, probe: &mut P) {
    let event = match probe.probe().await {
        Ok(health) => Event::Health {
            version: health.version,
            status: health.status,
        },
        Err(message) => Event::Error(message),
    };
    let _ = events.send(event);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    struct FakeProbe;
    impl HealthProbe for FakeProbe {
        fn probe(&mut self) -> BoxFuture<'_, Result<HealthSnapshot, String>> {
            Box::pin(async {
                Ok(HealthSnapshot {
                    version: "0.1.12-fake".into(),
                    status: "Healthy".into(),
                })
            })
        }
    }

    // Blocking recv_timeout needs a second worker; current_thread would starve the actor.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actor_roundtrips_initial_health_and_refresh() {
        let (commands, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        let (evt_tx, evt_rx) = mpsc::channel();
        let task = tokio::spawn(run_actor(FakeProbe, cmd_rx, evt_tx));

        let first = evt_rx.recv_timeout(Duration::from_secs(2)).expect("initial health");
        assert!(matches!(first, Event::Health { ref version, .. } if version == "0.1.12-fake"));

        commands.send(Command::RefreshHealth).expect("send refresh");
        let second = evt_rx.recv_timeout(Duration::from_secs(2)).expect("refreshed health");
        assert_eq!(first, second);

        commands.send(Command::Shutdown).expect("send shutdown");
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("actor stopped")
            .expect("no panic");
    }

    /// Exercises the exact probe the UI uses against a live gateway.
    /// Ignored by default so `cargo test` stays offline.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires a live OpenShell gateway at OPENSHELL_GATEWAY_ENDPOINT"]
    async fn sdk_probe_reads_live_gateway_version() {
        let mut probe = SdkProbe::new(GatewayConfig::from_env());
        let health = probe.probe().await.expect("live health probe");
        assert!(!health.version.is_empty(), "gateway version must not be empty");
        println!("live gateway: version={} status={}", health.version, health.status);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actor_reports_probe_failure() {
        struct Failing;
        impl HealthProbe for Failing {
            fn probe(&mut self) -> BoxFuture<'_, Result<HealthSnapshot, String>> {
                Box::pin(async { Err("boom".to_owned()) })
            }
        }
        let (_commands, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        let (evt_tx, evt_rx) = mpsc::channel();
        let task = tokio::spawn(run_actor(Failing, cmd_rx, evt_tx));

        assert_eq!(
            evt_rx.recv_timeout(Duration::from_secs(2)).expect("error event"),
            Event::Error("boom".into())
        );
        drop(_commands);
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("actor stopped")
            .expect("no panic");
    }
}
