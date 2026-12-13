use eframe::egui;
use fh_core::{Command, CreateSandboxRequest, Event, GatewayConfig, SandboxInfo, TaskSettings};
use fh_gateway::GatewayHandle;

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("FreeHand Console")
            .with_inner_size([1000.0, 640.0]),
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
    notice: Option<String>,
    sandboxes: Vec<SandboxInfo>,
    selected: Option<String>,
    logs: Vec<String>,
    watching: Option<String>,
    name: String,
    image: String,
    command: String,
    task_text: String,
    running: Option<String>,
    result: Option<fh_core::TaskOutcome>,
}

impl ConsoleApp {
    fn new() -> Self {
        let config = GatewayConfig::from_env();
        let endpoint = config.endpoint.clone();
        Self {
            gateway: GatewayHandle::start(config, TaskSettings::from_env()),
            endpoint,
            version: None,
            status: None,
            error: None,
            notice: None,
            sandboxes: Vec::new(),
            selected: None,
            logs: Vec::new(),
            watching: None,
            name: String::new(),
            image: "fmbprobe:latest".into(),
            command: "sleep infinity".into(),
            task_text: String::new(),
            running: None,
            result: None,
        }
    }
}

impl eframe::App for ConsoleApp {
    fn logic(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        let mut changed = false;
        self.gateway.drain(|event| {
            changed = true;
            match event {
                Event::Health { version, status } => {
                    self.version = Some(version);
                    self.status = Some(status);
                    self.error = None;
                }
                Event::Sandboxes(list) => {
                    if let Some(selected) = &self.selected {
                        if !list.iter().any(|item| &item.name == selected) {
                            self.selected = None;
                        }
                    }
                    self.sandboxes = list;
                }
                Event::Notice(text) => {
                    self.notice = Some(text);
                    self.error = None;
                }
                Event::Log { name, level, message } => {
                    if self.logs.len() > 500 {
                        self.logs.drain(..self.logs.len() - 500);
                    }
                    self.logs.push(format!("[{name} {level}] {message}"));
                }
                Event::LogEnded { name, reason } => {
                    self.logs.push(format!("[{name} log ended] {reason}"));
                    if self.watching.as_deref() == Some(name.as_str()) {
                        self.watching = None;
                    }
                }
                Event::TaskStarted { id } => {
                    self.running = Some(id);
                    self.result = None;
                    self.error = None;
                }
                Event::TaskFinished(outcome) => {
                    self.running = None;
                    if outcome.status == "error" || outcome.status == "rejected" {
                        self.error = Some(if outcome.detail.is_empty() {
                            outcome.status.clone()
                        } else {
                            format!("{}: {}", outcome.status, outcome.detail)
                        });
                    }
                    self.result = Some(outcome);
                }
                Event::Error(message) => self.error = Some(message),
            }
        });
        if changed {
            ctx.request_repaint();
        }
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        egui::Panel::left("sandboxes")
            .default_size(280.0)
            .show(ui, |ui| {
                ui.heading("Sandboxes");
                ui.separator();
                let sandboxes = self.sandboxes.clone();
                egui::ScrollArea::vertical().max_height(220.0).show(ui, |ui| {
                    for sandbox in &sandboxes {
                        let label = format!("{}  [{}]", sandbox.name, sandbox.phase);
                        if ui
                            .selectable_label(self.selected.as_deref() == Some(sandbox.name.as_str()), label)
                            .clicked()
                        {
                            self.selected = Some(sandbox.name.clone());
                            self.logs.clear();
                        }
                    }
                });
                ui.separator();
                ui.horizontal(|ui| {
                    if ui.button("Refresh").clicked() {
                        self.gateway.post(Command::RefreshHealth);
                        self.gateway.post(Command::ListSandboxes);
                    }
                    if ui.button("Stop logs").clicked() {
                        self.gateway.post(Command::StopLogs);
                        self.watching = None;
                    }
                });
                if let Some(name) = self.selected.clone() {
                    ui.horizontal(|ui| {
                        if ui.button("Stop").clicked() {
                            self.gateway.post(Command::StopSandbox(name.clone()));
                        }
                        if ui.button("Start").clicked() {
                            self.gateway.post(Command::StartSandbox(name.clone()));
                        }
                        if ui.button("Delete").clicked() {
                            self.gateway.post(Command::DeleteSandbox(name.clone()));
                        }
                        if ui.button("Watch logs").clicked() {
                            self.logs.clear();
                            self.watching = Some(name.clone());
                            self.gateway.post(Command::WatchLogs(name));
                        }
                    });
                }
                ui.separator();
                ui.label("Create sandbox");
                ui.label("Name");
                ui.text_edit_singleline(&mut self.name);
                ui.label("Image");
                ui.text_edit_singleline(&mut self.image);
                ui.label("Command");
                ui.text_edit_singleline(&mut self.command);
                if ui.button("Create").clicked() {
                    self.gateway.post(Command::CreateSandbox(CreateSandboxRequest {
                        name: self.name.clone(),
                        image: self.image.clone(),
                        command: self.command.clone(),
                    }));
                    self.name.clear();
                }
            });

        egui::CentralPanel::default().show(ui, |ui| {
            ui.heading("FreeHand Console");
            ui.label(format!("Gateway: {}", self.endpoint));
            ui.horizontal(|ui| {
                ui.label("Version:");
                match &self.version {
                    Some(version) => {
                        ui.monospace(version);
                        if let Some(status) = &self.status {
                            ui.label(format!("({status})"));
                        }
                    }
                    None => {
                        ui.label("connecting...");
                    }
                }
            });
            if let Some(notice) = &self.notice {
                ui.label(egui::RichText::new(notice).color(egui::Color32::GREEN));
            }
            if let Some(error) = &self.error {
                ui.label(egui::RichText::new(error).color(egui::Color32::RED));
            }
            ui.separator();
            ui.heading("Task (FHSP v1)");
            ui.label("Task text (sent to the workload via exec stdin):");
            ui.text_edit_multiline(&mut self.task_text);
            ui.horizontal(|ui| {
                let enabled = self.running.is_none();
                if ui.add_enabled(enabled, egui::Button::new("Run task")).clicked() {
                    let sandbox = self.selected.clone().unwrap_or_default();
                    if sandbox.is_empty() {
                        self.error = Some("select a sandbox first".to_owned());
                    } else if self.task_text.trim().is_empty() {
                        self.error = Some("task text is empty".to_owned());
                    } else {
                        self.gateway.post(Command::SubmitTask(fh_core::TaskSubmit {
                            text: self.task_text.clone(),
                            sandbox,
                        }));
                        self.error = None;
                        self.result = None;
                    }
                }
                if let Some(id) = &self.running {
                    ui.label(format!("running: {id}"));
                }
            });
            if let Some(result) = &self.result {
                ui.label(format!(
                    "result: {} | id={} | {}",
                    result.status,
                    result.id,
                    if result.detail.is_empty() { &result.summary } else { &result.detail }
                ));
            }
            ui.separator();
            ui.heading(match &self.watching {
                Some(name) => format!("Logs: {name}"),
                None => "Logs".to_owned(),
            });
            let logs = self.logs.clone();
            egui::ScrollArea::vertical().stick_to_bottom(true).show(ui, |ui| {
                for line in &logs {
                    ui.monospace(line);
                }
            });
        });
    }
}
