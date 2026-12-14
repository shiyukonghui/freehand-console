use eframe::egui;
use fh_core::{
    Command, CreateSandboxRequest, Event, GatewayConfig, ImageInfo, SandboxInfo, TaskSettings,
};
use fh_gateway::GatewayHandle;
use std::collections::HashMap;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Eq)]
enum View {
    Containers,
    Images,
    Volumes,
}

/// Ignore repeated start/stop clicks within this window (one command at a time).
const TOGGLE_COOLDOWN: Duration = Duration::from_millis(900);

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
    images: Vec<ImageInfo>,
    image_selected: Option<String>,
    image_default: Option<String>,
    /// Last start/stop toggle per sandbox, for click debouncing.
    last_toggle: HashMap<String, Instant>,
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
            images: Vec::new(),
            image_selected: None,
            image_default: None,
            last_toggle: HashMap::new(),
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
        let items = [
            (View::Containers, format!("▣   Containers  ({containers})")),
            (View::Images, "▤   Images".to_owned()),
            (View::Volumes, "▥   Volumes".to_owned()),
        ];
        for (view, label) in items {
            let selected = self.view == view;
            let fill = if selected {
                ui.visuals().selection.bg_fill
            } else {
                ui.visuals().widgets.inactive.bg_fill
            };
            let button = egui::Button::new(egui::RichText::new(label).size(15.0)).fill(fill);
            if ui.add_sized([196.0, 36.0], button).clicked() {
                self.view = view;
                if view == View::Images {
                    self.gateway.post(Command::ListImages);
                }
            }
        }
    }

    fn containers_list(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.heading("Containers");
            ui.add_space(ui.available_width() - 40.0);
            if ui.button("⟳").on_hover_text("Refresh").clicked() {
                self.gateway.post(Command::RefreshHealth);
                self.gateway.post(Command::ListSandboxes);
            }
        });
        let sandboxes = self.sandboxes.clone();
        let selected = self.selected.clone();
        egui::ScrollArea::vertical().show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.add_sized(
                    [180.0, 20.0],
                    egui::Label::new(egui::RichText::new("Name").strong().size(14.0)),
                );
                ui.add_sized(
                    [90.0, 20.0],
                    egui::Label::new(egui::RichText::new("Phase").strong().size(14.0)),
                );
                ui.add_sized(
                    [100.0, 20.0],
                    egui::Label::new(egui::RichText::new("Workspace").strong().size(14.0)),
                );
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
                            if ui
                                .selectable_label(
                                    selected.as_deref() == Some(sandbox.name.as_str()),
                                    name,
                                )
                                .clicked()
                            {
                                self.selected = Some(sandbox.name.clone());
                            }
                            ui.add_sized(
                                [90.0, 28.0],
                                egui::Label::new(egui::RichText::new(&sandbox.phase).size(15.0)),
                            );
                            ui.add_sized(
                                [100.0, 28.0],
                                egui::Label::new(
                                    egui::RichText::new(&sandbox.workspace).size(15.0),
                                ),
                            );
                            let running = sandbox.phase == "Ready";
                            let now = Instant::now();
                            let cooling = self.last_toggle.get(&sandbox.name).is_some_and(|last| {
                                now.saturating_duration_since(*last) < TOGGLE_COOLDOWN
                            });
                            let (icon, hover) = if cooling {
                                ("◌", "Please wait…")
                            } else if running {
                                ("■", "Stop")
                            } else {
                                ("▶", "Start")
                            };
                            if ui
                                .button(
                                    egui::RichText::new(icon)
                                        .color(egui::Color32::from_rgb(43, 105, 255)),
                                )
                                .on_hover_text(hover)
                                .clicked()
                                && !cooling
                            {
                                self.last_toggle.insert(sandbox.name.clone(), now);
                                ui.ctx().request_repaint_after(TOGGLE_COOLDOWN);
                                if running {
                                    self.gateway
                                        .post(Command::StopSandbox(sandbox.name.clone()));
                                } else {
                                    self.gateway
                                        .post(Command::StartSandbox(sandbox.name.clone()));
                                }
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
                                self.gateway
                                    .post(Command::DeleteSandbox(sandbox.name.clone()));
                            }
                        });
                    });
            }
        });
    }

    fn images_list(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.heading("Images");
            ui.add_space(ui.available_width() - 40.0);
            if ui.button("⟳").on_hover_text("Refresh images").clicked() {
                self.gateway.post(Command::ListImages);
            }
        });
        ui.separator();
        let images = self.images.clone();
        egui::ScrollArea::vertical().show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.add_sized([22.0, 20.0], egui::Label::new(""));
                ui.add_sized([22.0, 20.0], egui::Label::new(""));
                ui.add_sized(
                    [210.0, 20.0],
                    egui::Label::new(egui::RichText::new("REPOSITORY").strong().size(13.0)),
                );
                ui.add_sized(
                    [70.0, 20.0],
                    egui::Label::new(egui::RichText::new("TAG").strong().size(13.0)),
                );
                ui.add_sized(
                    [130.0, 20.0],
                    egui::Label::new(egui::RichText::new("IMAGE ID").strong().size(13.0)),
                );
                ui.add_sized(
                    [100.0, 20.0],
                    egui::Label::new(egui::RichText::new("CREATED").strong().size(13.0)),
                );
                ui.add_sized(
                    [80.0, 20.0],
                    egui::Label::new(egui::RichText::new("SIZE").strong().size(13.0)),
                );
            });
            ui.separator();
            for image in &images {
                let selected = self.image_selected.as_deref() == Some(image.name.as_str());
                let default = self.image_default.as_deref() == Some(image.name.as_str());
                egui::Frame::new()
                    .fill(if selected {
                        ui.visuals().selection.bg_fill
                    } else {
                        ui.visuals().faint_bg_color
                    })
                    .inner_margin(egui::Margin::symmetric(4, 3))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            let mut checked = selected;
                            if ui.checkbox(&mut checked, "").clicked() {
                                self.image_selected = if checked {
                                    Some(image.name.clone())
                                } else {
                                    None
                                };
                            }
                            if ui.add(egui::RadioButton::new(default, "")).clicked() {
                                self.image_default = Some(image.name.clone());
                            }
                            ui.add_sized(
                                [210.0, 22.0],
                                egui::Label::new(egui::RichText::new(&image.name).size(14.0)),
                            );
                            ui.add_sized(
                                [70.0, 22.0],
                                egui::Label::new(egui::RichText::new(&image.tag).size(14.0)),
                            );
                            ui.add_sized(
                                [130.0, 22.0],
                                egui::Label::new(
                                    egui::RichText::new(&image.id).monospace().size(13.0),
                                ),
                            );
                            ui.add_sized(
                                [100.0, 22.0],
                                egui::Label::new(egui::RichText::new(&image.created).size(14.0)),
                            );
                            ui.add_sized(
                                [80.0, 22.0],
                                egui::Label::new(egui::RichText::new(&image.size).size(14.0)),
                            );
                            if ui
                                .button("▶")
                                .on_hover_text("Run container from image")
                                .clicked()
                            {
                                self.gateway
                                    .post(Command::CreateSandbox(CreateSandboxRequest {
                                        name: format!(
                                            "{}-{}",
                                            image.name.replace('/', "-"),
                                            image.tag
                                        ),
                                        image: image.source.clone(),
                                        command: "sleep infinity".to_owned(),
                                    }));
                            }
                            if ui.button("⋮").on_hover_text("More actions").clicked() {
                                self.image_selected = Some(image.name.clone());
                            }
                            if ui.button("🗑").on_hover_text("Remove image").clicked() {
                                self.images.retain(|item| item.name != image.name);
                                if self.image_selected.as_deref() == Some(image.name.as_str()) {
                                    self.image_selected = None;
                                }
                                self.notice = Some(format!("removed {}", image.name));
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
        let Some(name) = self.task_for.clone() else {
            return;
        };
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
        if !open {
            self.task_for = None;
        }
    }

    fn logs_window(&mut self, ctx: &egui::Context) {
        let Some(name) = self.logs_for.clone() else {
            return;
        };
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
                egui::ScrollArea::vertical()
                    .stick_to_bottom(true)
                    .show(ui, |ui| {
                        for line in &logs {
                            ui.monospace(line);
                        }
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
                        if !list.iter().any(|item| &item.name == selected) {
                            self.selected = None;
                        }
                    }
                    self.sandboxes = list;
                }
                Event::Images(list) => {
                    if let Some(selected) = &self.image_selected {
                        if !list.iter().any(|item| &item.name == selected) {
                            self.image_selected = None;
                        }
                    }
                    self.images = list;
                }
                Event::Notice(text) => {
                    self.notice = Some(text);
                    self.error = None;
                }
                Event::Log {
                    name,
                    level,
                    message,
                } => {
                    if self.logs.len() > 500 {
                        self.logs.drain(..self.logs.len() - 500);
                    }
                    self.logs.push(format!("[{name} {level}] {message}"));
                }
                Event::LogEnded { name, reason } => {
                    self.logs.push(format!("[{name} log ended] {reason}"));
                    if self.logs_for.as_deref() == Some(name.as_str()) {
                        self.logs_for = None;
                    }
                }
                Event::TaskStarted { .. } => {}
                Event::TaskFinished(outcome) => {
                    if outcome.status == "done" {
                        self.notice =
                            Some(format!("task {} done: {}", outcome.id, outcome.summary));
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
        if changed {
            ctx.request_repaint();
        }
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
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
        egui::Panel::left("nav")
            .exact_size(220.0)
            .resizable(false)
            .show(ui, |ui| self.nav_panel(ui));
        egui::CentralPanel::default().show(ui, |ui| {
            ui.set_min_width(640.0);
            match self.view {
                View::Containers => self.containers_list(ui),
                View::Images => self.images_list(ui),
                View::Volumes => self.placeholder_list(ui, "Volumes",
                    "OpenShell gateway exposes no volume list API; volumes are placeholders for now."),
            }
        });
        self.task_window(ui.ctx());
        self.logs_window(ui.ctx());
    }
}
