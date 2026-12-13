use eframe::egui;
use fh_core::{Command, CreateSandboxRequest, Event, GatewayConfig, SandboxInfo, TaskSettings};
use fh_gateway::GatewayHandle;

#[derive(Clone, Copy, PartialEq, Eq)]
enum View { Containers, Images, Volumes }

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
    logs_for: Option<String>,
    logs: Vec<String>,
    task_for: Option<String>,
    task_text: String,
    name: String,
    image: String,
    command: String,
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
            logs_for: None,
            logs: Vec::new(),
            task_for: None,
            task_text: String::new(),
            name: String::new(),
            image: "fmbprobe:latest".into(),
            command: "sleep infinity".into(),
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
        if ui.button("⟳  Refresh").clicked() {
            self.gateway.post(Command::RefreshHealth);
            self.gateway.post(Command::ListSandboxes);
        }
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
            ui.horizontal(|ui| {
                ui.add_sized([180.0, 20.0], egui::Label::new(egui::RichText::new("Name").strong().size(14.0)));
                ui.add_sized([90.0, 20.0], egui::Label::new(egui::RichText::new("Phase").strong().size(14.0)));
                ui.add_sized([100.0, 20.0], egui::Label::new(egui::RichText::new("Workspace").strong().size(14.0)));
                ui.label(egui::RichText::new("Actions").strong().size(14.0));
            });
            ui.separator();
            for (index, sandbox) in sandboxes.iter().enumerate() {
                let background = if index % 2 == 0 {
                    ui.visuals().faint_bg_color
                } else {
                    ui.visuals().panel_fill
                };
                egui::Frame::new()
                    .fill(background)
                    .inner_margin(egui::Margin::symmetric(8, 6))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            let name = egui::RichText::new(&sandbox.name).size(17.0);
                            if ui.selectable_label(
                                selected.as_deref() == Some(sandbox.name.as_str()), name,
                            ).clicked() {
                                self.selected = Some(sandbox.name.clone());
                            }
                            ui.add_sized([90.0, 28.0], egui::Label::new(
                                egui::RichText::new(&sandbox.phase).size(15.0)));
                            ui.add_sized([100.0, 28.0], egui::Label::new(
                                egui::RichText::new(&sandbox.workspace).size(15.0)));
                            if ui.button("▶").on_hover_text("Start").clicked() {
                                self.gateway.post(Command::StartSandbox(sandbox.name.clone()));
                            }
                            if ui.button("■").on_hover_text("Stop").clicked() {
                                self.gateway.post(Command::StopSandbox(sandbox.name.clone()));
                            }
                            if ui.button("☰").on_hover_text("View logs").clicked() {
                                self.logs.clear();
                                self.logs_for = Some(sandbox.name.clone());
                                self.gateway.post(Command::WatchLogs(sandbox.name.clone()));
                            }
                            if ui.button("➤").on_hover_text("Run FHSP task").clicked() {
                                self.task_for = Some(sandbox.name.clone());
                                self.task_text.clear();
                            }
                            if ui.button("✕").on_hover_text("Delete").clicked() {
                                self.gateway.post(Command::DeleteSandbox(sandbox.name.clone()));
                            }
                        });
                    });
            }
        });
    }

    fn placeholder_list(&mut self, ui: &mut egui::Ui, title: &str, message: &str) {
        ui.heading(title);
        ui.label(egui::RichText::new(message).weak());
        ui.separator();
        ui.label("No items to display.");
    }

    fn task_window(&mut self, ctx: &egui::Context) {
        let Some(name) = self.task_for.clone() else { return; };
        let mut open = true;
        egui::Window::new(format!("Run task: {name}"))
            .open(&mut open)
            .default_size([560.0, 320.0])
            .show(ctx, |ui| {
                ui.label("Task text (sent to the workload via exec stdin):");
                ui.text_edit_multiline(&mut self.task_text);
                if ui.button("➤  Run task").clicked() {
                    if self.task_text.trim().is_empty() {
                        self.error = Some("task text is empty".to_owned());
                    } else {
                        self.gateway.post(Command::SubmitTask(fh_core::TaskSubmit {
                            text: self.task_text.clone(),
                            sandbox: name.clone(),
                        }));
                        self.error = None;
                        self.task_for = None;
                    }
                }
            });
        if !open { self.task_for = None; }
    }

    fn logs_window(&mut self, ctx: &egui::Context) {
        let Some(name) = self.logs_for.clone() else { return; };
        let mut open = true;
        egui::Window::new(format!("Logs: {name}"))
            .open(&mut open)
            .default_size([900.0, 560.0])
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    if ui.button("■  Stop logs").clicked() {
                        self.gateway.post(Command::StopLogs);
                    }
                });
                ui.separator();
                let logs = self.logs.clone();
                egui::ScrollArea::vertical().stick_to_bottom(true).show(ui, |ui| {
                    for line in &logs { ui.monospace(line); }
                });
            });
        if !open {
            self.gateway.post(Command::StopLogs);
            self.logs_for = None;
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
                    if self.logs_for.as_deref() == Some(name.as_str()) { self.logs_for = None; }
                }
                Event::TaskStarted { .. } => {}
                Event::TaskFinished(outcome) => {
                    if outcome.status == "done" {
                        self.notice = Some(format!("task {} done: {}", outcome.id, outcome.summary));
                        self.error = None;
                    } else {
                        self.error = Some(if outcome.detail.is_empty() {
                            format!("task {}", outcome.status)
                        } else {
                            format!("task {}: {}", outcome.status, outcome.detail)
                        });
                    }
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
        });
        self.task_window(ui.ctx());
        self.logs_window(ui.ctx());
    }
}
