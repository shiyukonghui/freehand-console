use eframe::egui;
use fh_core::{Command, CreateSandboxRequest, Event, GatewayConfig, SandboxInfo, TaskSettings};
use fh_gateway::GatewayHandle;

#[derive(Clone, Copy, PartialEq, Eq)]
enum View {
    Containers,
    Images,
    Volumes,
}

impl View {
    fn label(self) -> &'static str {
        match self {
            Self::Containers => "Containers",
            Self::Images => "Images",
            Self::Volumes => "Volumes",
        }
    }
}

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("FreeHand Console")
            .with_inner_size([1100.0, 700.0]),
        system_font_fallback: true,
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
    view: View,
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
            view: View::Containers,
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

    fn nav_panel(&mut self, ui: &mut egui::Ui) {
        if let Some(notice) = &self.notice {
            ui.label(egui::RichText::new(notice).color(egui::Color32::GREEN));
        }
        if let Some(error) = &self.error {
            ui.label(egui::RichText::new(error).color(egui::Color32::RED));
        }
        ui.separator();
        ui.label(egui::RichText::new("RESOURCES").weak().small());
        let containers = self.sandboxes.len();
        if ui.selectable_label(self.view == View::Containers, format!("▣  Containers  ({containers})")).clicked() {
            self.view = View::Containers;
        }
        if ui.selectable_label(self.view == View::Images, "▤  Images").clicked() {
            self.view = View::Images;
        }
        if ui.selectable_label(self.view == View::Volumes, "▥  Volumes").clicked() {
            self.view = View::Volumes;
        }
        ui.separator();
        ui.horizontal(|ui| {
            if ui.button("⟳").on_hover_text("Refresh").clicked() {
                self.gateway.post(Command::RefreshHealth);
                self.gateway.post(Command::ListSandboxes);
            }
            if ui.button("⊘").on_hover_text("Stop logs").clicked() {
                self.gateway.post(Command::StopLogs);
                self.watching = None;
            }
        });
        ui.separator();
        ui.label(egui::RichText::new("CREATE SANDBOX").weak().small());
        ui.label("Name");
        ui.text_edit_singleline(&mut self.name);
        ui.label("Image");
        ui.text_edit_singleline(&mut self.image);
        ui.label("Command");
        ui.text_edit_singleline(&mut self.command);
        if ui.button("＋  Create").clicked() {
            self.gateway.post(Command::CreateSandbox(CreateSandboxRequest {
                name: self.name.clone(),
                image: self.image.clone(),
                command: self.command.clone(),
            }));
            self.name.clear();
        }
    }

    fn containers_list(&mut self, ui: &mut egui::Ui) {
        ui.heading("Containers");
        let sandboxes = self.sandboxes.clone();
        let selected = self.selected.clone();
        egui::ScrollArea::vertical().show(ui, |ui| {
            egui::Grid::new("containers").num_columns(4).striped(true).show(ui, |ui| {
                ui.strong("Name");
                ui.strong("Phase");
                ui.strong("Workspace");
                ui.strong("Actions");
                ui.end_row();
                for sandbox in &sandboxes {
                    if ui.selectable_label(selected.as_deref() == Some(sandbox.name.as_str()), &sandbox.name).clicked() {
                        self.selected = Some(sandbox.name.clone());
                        self.logs.clear();
                    }
                    ui.label(&sandbox.phase);
                    ui.label(&sandbox.workspace);
                    ui.horizontal(|ui| {
                        if ui.button("▶").on_hover_text("Start").clicked() {
                            self.gateway.post(Command::StartSandbox(sandbox.name.clone()));
                        }
                        if ui.button("■").on_hover_text("Stop").clicked() {
                            self.gateway.post(Command::StopSandbox(sandbox.name.clone()));
                        }
                        if ui.button("☰").on_hover_text("Watch logs").clicked() {
                            self.logs.clear();
                            self.watching = Some(sandbox.name.clone());
                            self.gateway.post(Command::WatchLogs(sandbox.name.clone()));
                        }
                        if ui.button("✕").on_hover_text("Delete").clicked() {
                            self.gateway.post(Command::DeleteSandbox(sandbox.name.clone()));
                        }
                    });
                    ui.end_row();
                }
            });
        });
    }

    fn placeholder_list(&mut self, ui: &mut egui::Ui, title: &str, message: &str) {
        ui.heading(title);
        ui.label(egui::RichText::new(message).weak());
        ui.separator();
        ui.label("No items to display.");
    }

    fn task_panel(&mut self, ui: &mut egui::Ui) {
        ui.heading("Task (FHSP v1)");
        ui.label("Task text (sent to the workload via exec stdin):");
        ui.text_edit_multiline(&mut self.task_text);
        ui.horizontal(|ui| {
            let enabled = self.running.is_none();
            if ui.add_enabled(enabled, egui::Button::new("▶  Run task")).clicked() {
                let sandbox = self.selected.clone().unwrap_or_default();
                if sandbox.is_empty() {
                    self.error = Some("select a container first".to_owned());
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
            if let Some(id) = &self.running { ui.label(format!("running: {id}")); }
        });
        if let Some(result) = &self.result {
            ui.label(format!("result: {} | id={} | {}",
                result.status, result.id,
                if result.detail.is_empty() { &result.summary } else { &result.detail }));
        }
    }

    fn logs_panel(&mut self, ui: &mut egui::Ui) {
        ui.heading(match &self.watching {
            Some(name) => format!("Logs: {name}"),
            None => "Logs".to_owned(),
        });
        let logs = self.logs.clone();
        egui::ScrollArea::vertical().stick_to_bottom(true).show(ui, |ui| {
            for line in &logs { ui.monospace(line); }
        });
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
                        if !list.iter().any(|item| &item.name == selected) { self.selected = None; }
                    }
                    self.sandboxes = list;
                }
                Event::Notice(text) => { self.notice = Some(text); self.error = None; }
                Event::Log { name, level, message } => {
                    if self.logs.len() > 500 { self.logs.drain(..self.logs.len() - 500); }
                    self.logs.push(format!("[{name} {level}] {message}"));
                }
                Event::LogEnded { name, reason } => {
                    self.logs.push(format!("[{name} log ended] {reason}"));
                    if self.watching.as_deref() == Some(name.as_str()) { self.watching = None; }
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
        if changed { ctx.request_repaint(); }
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        egui::Panel::top("top_bar").show(ui, |ui| {
            ui.heading("FreeHand Console");
        });
        egui::Panel::bottom("status_bar").show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label(egui::RichText::new(format!("Gateway: {}", self.endpoint)).small());
                ui.separator();
                let version = match (&self.version, &self.status) {
                    (Some(version), Some(status)) => format!("Version: {version} ({status})"),
                    (Some(version), None) => format!("Version: {version}"),
                    _ => "Version: connecting...".to_owned(),
                };
                ui.label(egui::RichText::new(version).small());
            });
        });
        egui::Panel::left("nav").default_size(220.0).show(ui, |ui| self.nav_panel(ui));
        egui::CentralPanel::default().show(ui, |ui| {
            match self.view {
                View::Containers => self.containers_list(ui),
                View::Images => self.placeholder_list(ui, "Images",
                    "OpenShell gateway exposes no image list API; images are placeholders for now."),
                View::Volumes => self.placeholder_list(ui, "Volumes",
                    "OpenShell gateway exposes no volume list API; volumes are placeholders for now."),
            }
            ui.separator();
            self.task_panel(ui);
            ui.separator();
            self.logs_panel(ui);
        });
    }
}
