use eframe::egui;
use fh_core::{Command, Event, GatewayConfig};
use fh_gateway::GatewayHandle;

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("FreeHand Console")
            .with_inner_size([880.0, 520.0]),
        ..Default::default()
    };
    eframe::run_native(
        "FreeHand Console",
        options,
        Box::new(|_cc| Ok(Box::new(ConsoleApp::new()))),
    )
}

struct ConsoleApp {
    gateway: GatewayHandle,
    endpoint: String,
    version: Option<String>,
    status: Option<String>,
    error: Option<String>,
}

impl ConsoleApp {
    fn new() -> Self {
        let config = GatewayConfig::from_env();
        let endpoint = config.endpoint.clone();
        Self {
            gateway: GatewayHandle::start(config),
            endpoint,
            version: None,
            status: None,
            error: None,
        }
    }
}

impl eframe::App for ConsoleApp {
    fn logic(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        let changed = self.gateway.drain(|event| match event {
            Event::Health { version, status } => {
                self.version = Some(version);
                self.status = Some(status);
                self.error = None;
            }
            Event::Error(message) => self.error = Some(message),
        });
        if changed {
            ctx.request_repaint();
        }
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        egui::CentralPanel::default().show(ui, |ui| {
            ui.heading("FreeHand Console");
            ui.separator();
            ui.label(format!("OpenShell gateway: {}", self.endpoint));
            ui.add_space(8.0);
            match (&self.version, &self.error) {
                (Some(version), _) => {
                    ui.horizontal(|ui| {
                        ui.label("Gateway version:");
                        ui.monospace(version);
                    });
                    if let Some(status) = &self.status {
                        ui.label(format!("Status: {status}"));
                    }
                }
                (None, Some(error)) => {
                    ui.colored_label(egui::Color32::RED, format!("Connection error: {error}"));
                }
                (None, None) => {
                    ui.label("Connecting...");
                }
            }
            ui.add_space(12.0);
            if ui.button("Refresh health").clicked() {
                self.error = None;
                self.gateway.post(Command::RefreshHealth);
            }
        });
    }
}
