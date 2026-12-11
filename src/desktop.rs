//! Native desktop: UI state stays on the main thread; DB work stays on one worker.
use crate::{
    cli,
    config::Config,
    executor::{self, Outcome},
    metadata::History,
    model::{Event, Filter},
    operations::{Options, Plan},
    parser::{self, ScanOptions},
    rowdata,
    store::{Page, Store},
};
use anyhow::{Result, ensure};
use eframe::egui::{self, Color32, RichText};
use egui_extras::{Column, TableBuilder};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
};

pub fn run(
    config: Config,
    config_path: PathBuf,
    index: PathBuf,
    source: String,
    dsn: String,
) -> Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1280.0, 800.0])
            .with_min_inner_size([900.0, 600.0]),
        ..Default::default()
    };
    eframe::run_native(
        "Binlog Explorer",
        options,
        Box::new(move |cc| {
            cc.egui_ctx.set_visuals(egui::Visuals::dark());
            Ok(Box::new(Desktop::new(
                config,
                config_path,
                index,
                source,
                dsn,
                Some(cc.egui_ctx.clone()),
            )))
        }),
    )
    .map_err(|_| anyhow::anyhow!("desktop startup failed; check display/OpenGL availability"))
}
#[derive(Clone)]
enum Work {
    Load,
    Page(Filter, usize, String),
    Detail(i64, String),
    Prepare(Filter, Options),
    Scan(String, String, bool, String),
    Execute(Plan),
    Export(Plan, String),
    Save(Config, PathBuf),
    Report(Plan, Outcome, String),
}
struct Request {
    id: u64,
    owner: u64,
    index: PathBuf,
    config: Config,
    dsn: String,
    cancel: Arc<AtomicBool>,
    work: Work,
}
struct Inspection {
    event: Event,
    differences: Vec<rowdata::Difference>,
    column_types: BTreeMap<String, String>,
    transaction: String,
}
enum Reply {
    Progress(String),
    Loaded(Vec<(String, String, String)>),
    Page(Filter, Page),
    Detail(Box<Inspection>),
    Prepared(Filter, Plan),
    Scanned(Vec<(String, parser::ScanResult)>),
    Executed(Plan, Outcome),
    Saved(String),
}
struct Message {
    id: u64,
    owner: u64,
    index: PathBuf,
    result: Result<Reply, String>,
}
fn perform(request: &Request, mut notify: impl FnMut(String)) -> Result<Reply> {
    let open = || -> Result<Store> {
        let store = Store::open(&request.index, false)?;
        store.install_cancel(request.cancel.clone())?;
        Ok(store)
    };
    match &request.work {
        Work::Load => Ok(Reply::Loaded(open()?.navigator()?)),
        Work::Page(f, size, cursor) => Ok(Reply::Page(f.clone(), open()?.page(f, *size, cursor)?)),
        Work::Detail(id, source) => {
            let store = open()?;
            let event = store.detail(*id, source)?;
            let before = if event.before.is_empty() {
                Default::default()
            } else {
                rowdata::decode(&event.before, event.encoding)?
            };
            let after = if event.after.is_empty() {
                Default::default()
            } else {
                rowdata::decode(&event.after, event.encoding)?
            };
            let differences = rowdata::diff(&before, &after, false)
                .into_iter()
                .map(|mut d| {
                    d.before = clip(&d.before, 4096);
                    d.after = clip(&d.after, 4096);
                    d
                })
                .collect();
            let column_types = event
                .snapshot
                .as_ref()
                .map(|s| {
                    s.columns
                        .iter()
                        .map(|c| {
                            (
                                c.name.clone(),
                                format!(
                                    "{} {}{}{}",
                                    c.column_type,
                                    c.charset,
                                    if c.pk_ordinal > 0 { " KEY" } else { "" },
                                    if c.generated { " GENERATED" } else { "" }
                                ),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();
            let transaction = if store.version >= 3 && !event.transaction_id.is_empty() {
                store.db.query_row("SELECT status,COALESCE(gtid,''),COALESCE(unsupported,'') FROM source_transactions WHERE id=?",[&event.transaction_id],|r|Ok(format!("{} · GTID {} · {}",r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?)))?
            } else {
                "unknown".into()
            };
            Ok(Reply::Detail(Box::new(Inspection {
                event,
                differences,
                column_types,
                transaction,
            })))
        }
        Work::Prepare(f, options) => {
            ensure!(
                options.reverse || !f.from.is_empty(),
                "Recover requires a From timestamp"
            );
            let store = open()?;
            let budget = request.config.resources.max_memory_mb.min(64) as usize * 1048576;
            let mut events = store.bounded_query(f, 20000, budget)?;
            events.sort_by(|a, b| a.order().cmp(&b.order()));
            Ok(Reply::Prepared(
                f.clone(),
                Plan::prepare(&store, events, options.clone())?,
            ))
        }
        Work::Scan(folder, source, clear, metadata) => {
            let folder = PathBuf::from(folder);
            let paths = parser::files(&folder)?;
            let source = parser::source_id(&folder, source)?;
            let history = if metadata.is_empty() {
                None
            } else {
                Some(History::load(&PathBuf::from(metadata))?)
            };
            let store = Store::open(&request.index, true)?;
            let pool = request.config.metadata_pool(&request.dsn)?;
            let opts = ScanOptions {
                source: &source,
                clear: *clear,
                batch_rows: request.config.scan.batch_rows as usize,
                batch_bytes: request.config.scan.batch_bytes_mb as usize * 1048576,
                history: history.as_ref(),
                mapping: &request.config.schema_mapping,
                cancelled: &request.cancel,
                mysql_options: Some(request.config.mysql_options(&request.dsn)?),
                mysql_pool: Some(&pool),
            };
            let mut results = Vec::new();
            for path in paths {
                let name = path.file_name().unwrap().to_string_lossy().to_string();
                let result = parser::scan_file(&path, &store, None, &opts, |r| {
                    notify(format!("Scanning {name}: {} new events", r.added))
                })?;
                let pending = result.pending;
                results.push((path.file_name().unwrap().to_string_lossy().into(), result));
                if pending {
                    break;
                }
            }
            Ok(Reply::Scanned(results))
        }
        Work::Execute(plan) => {
            let store = open()?;
            plan.revalidate(&store)?;
            ensure!(
                !request.cancel.load(Ordering::Relaxed),
                "operation cancelled"
            );
            Ok(Reply::Executed(
                plan.clone(),
                executor::execute(
                    plan,
                    request.config.mysql_options(&request.dsn)?,
                    &request.cancel,
                    |_| {},
                ),
            ))
        }
        Work::Export(plan, path) => {
            let mut file = cli::open_private(&PathBuf::from(path))?;
            plan.write_sql(&mut file)?;
            file.sync_all()?;
            Ok(Reply::Saved("SQL saved".into()))
        }
        Work::Save(config, path) => {
            config.save(path)?;
            Ok(Reply::Saved("Settings saved".into()))
        }
        Work::Report(plan, outcome, path) => {
            cli::write_private(
                &PathBuf::from(path),
                &serde_json::to_vec_pretty(
                    &serde_json::json!({"summary":outcome.report,"events":cli::event_results(plan,&outcome.report)}),
                )?,
            )?;
            Ok(Reply::Saved("Report saved".into()))
        }
    }
}
#[derive(Default)]
struct Tab {
    id: u64,
    title: String,
    filter: Filter,
    page: Page,
    back: Vec<String>,
    detail: Option<Box<Inspection>>,
    selected: Option<i64>,
    pending: u64,
}
#[derive(Clone, Copy, PartialEq)]
enum View {
    Events,
    Restore,
    Recover,
    Scan,
    Settings,
}
pub struct Desktop {
    config: Config,
    config_path: PathBuf,
    index: String,
    dsn: String,
    source: String,
    navigator: Vec<(String, String, String)>,
    tabs: Vec<Tab>,
    active: usize,
    view: View,
    tx: SyncSender<Request>,
    rx: Receiver<Message>,
    next_id: u64,
    busy: bool,
    cancel: Arc<AtomicBool>,
    message: String,
    error: bool,
    folder: String,
    metadata: String,
    clear: bool,
    scan_results: Vec<(String, parser::ScanResult)>,
    operation_filter: Filter,
    allow_partial: bool,
    continue_on_error: bool,
    plan: Option<Plan>,
    sql: String,
    output: String,
    report_path: String,
    outcome: Option<Outcome>,
    outcome_plan: Option<Plan>,
    confirm_execute: bool,
    mapping_source: String,
    mapping_target: String,
}
impl Desktop {
    pub fn new(
        config: Config,
        config_path: PathBuf,
        index: PathBuf,
        source: String,
        dsn: String,
        ctx: Option<egui::Context>,
    ) -> Self {
        let (tx, requests) = mpsc::sync_channel::<Request>(1);
        let (messages, rx) = mpsc::sync_channel(1);
        std::thread::spawn(move || {
            while let Ok(request) = requests.recv() {
                let mut last_update = std::time::Instant::now() - std::time::Duration::from_secs(1);
                let result = perform(&request, |text| {
                    if last_update.elapsed() < std::time::Duration::from_millis(100) {
                        return;
                    }
                    last_update = std::time::Instant::now();
                    let _ = messages.send(Message {
                        id: request.id,
                        owner: request.owner,
                        index: request.index.clone(),
                        result: Ok(Reply::Progress(text)),
                    });
                    if let Some(ctx) = &ctx {
                        ctx.request_repaint();
                    }
                })
                .map_err(|e| e.to_string());
                if messages
                    .send(Message {
                        id: request.id,
                        owner: request.owner,
                        index: request.index,
                        result,
                    })
                    .is_err()
                {
                    break;
                }
                if let Some(ctx) = &ctx {
                    ctx.request_repaint();
                }
            }
        });
        let tab = Tab {
            id: 1,
            title: "Events".into(),
            filter: Filter {
                source: source.clone(),
                ..Default::default()
            },
            ..Default::default()
        };
        Self {
            metadata: config.metadata_file.clone(),
            config,
            config_path,
            index: index.to_string_lossy().into(),
            dsn,
            source,
            navigator: Vec::new(),
            tabs: vec![tab],
            active: 0,
            view: View::Events,
            tx,
            rx,
            next_id: 2,
            busy: false,
            cancel: Arc::new(AtomicBool::new(false)),
            message: "Open an index or scan a binlog folder".into(),
            error: false,
            folder: String::new(),
            clear: false,
            scan_results: Vec::new(),
            operation_filter: Filter::default(),
            allow_partial: false,
            continue_on_error: false,
            plan: None,
            sql: String::new(),
            output: "recovery.sql".into(),
            report_path: "execution-report.json".into(),
            outcome: None,
            outcome_plan: None,
            confirm_execute: false,
            mapping_source: String::new(),
            mapping_target: String::new(),
        }
    }
    fn send(&mut self, owner: u64, work: Work) {
        if self.busy {
            return;
        }
        let id = self.next_id;
        self.next_id += 1;
        self.cancel = Arc::new(AtomicBool::new(false));
        let request = Request {
            id,
            owner,
            index: PathBuf::from(&self.index),
            config: self.config.clone(),
            dsn: self.dsn.clone(),
            cancel: self.cancel.clone(),
            work,
        };
        if self.tx.try_send(request).is_ok() {
            self.busy = true;
            self.message = "Working…".into();
            self.error = false;
            if let Some(tab) = self.tabs.iter_mut().find(|t| t.id == owner) {
                tab.pending = id;
            }
        }
    }
    fn receive(&mut self) {
        while let Ok(message) = self.rx.try_recv() {
            if !matches!(&message.result, Ok(Reply::Progress(_))) {
                self.busy = false;
            }
            if message.index != std::path::Path::new(&self.index) {
                continue;
            }
            match message.result {
                Err(error) => {
                    self.message = error;
                    self.error = true;
                }
                Ok(reply) => {
                    self.error = false;
                    self.message = "Ready".into();
                    match reply {
                        Reply::Progress(text) => self.message = text,
                        Reply::Loaded(nav) => self.navigator = nav,
                        Reply::Page(filter, page) => {
                            if let Some(tab) = self.tabs.iter_mut().find(|t| {
                                t.id == message.owner
                                    && t.pending == message.id
                                    && t.filter == filter
                            }) {
                                tab.page = page;
                                tab.detail = None;
                                tab.selected = None;
                            }
                        }
                        Reply::Detail(event) => {
                            if let Some(tab) = self.tabs.iter_mut().find(|t| {
                                t.id == message.owner
                                    && t.pending == message.id
                                    && t.selected == Some(event.event.id)
                            }) {
                                tab.detail = Some(event);
                            }
                        }
                        Reply::Prepared(filter, plan) => {
                            let current = self.options();
                            if filter != self.operation_filter
                                || plan.options.reverse != current.reverse
                                || plan.options.allow_partial != current.allow_partial
                                || plan.options.continue_on_error != current.continue_on_error
                                || plan.options.mapping != current.mapping
                                || !matches!(self.view, View::Restore | View::Recover)
                            {
                                continue;
                            }
                            let mut sql = PreviewBuffer::default();
                            match plan.write_sql(&mut sql) {
                                Ok(()) => {
                                    self.sql = String::from_utf8_lossy(&sql.bytes).into_owned();
                                    if sql.truncated {
                                        self.sql +=
                                            "\n… (display truncated; export retains complete SQL)";
                                    }
                                    self.plan = Some(plan);
                                    self.outcome = None;
                                    self.outcome_plan = None;
                                }
                                Err(e) => {
                                    self.message = e.to_string();
                                    self.error = true;
                                }
                            }
                        }
                        Reply::Scanned(results) => {
                            self.message = format!(
                                "{} files; {} new events; {} pending",
                                results.len(),
                                results.iter().map(|(_, r)| r.added).sum::<usize>(),
                                results.iter().filter(|(_, r)| r.pending).count()
                            );
                            self.scan_results = results;
                            self.send(0, Work::Load);
                        }
                        Reply::Executed(plan, outcome) => {
                            self.message = outcome.error.clone().unwrap_or_else(|| {
                                format!(
                                    "Applied {}; committed {}; rolled back {}; unknown {}",
                                    outcome.report.applied,
                                    outcome.report.committed,
                                    outcome.report.rolled_back,
                                    outcome.report.unknown
                                )
                            });
                            self.error = outcome.error.is_some();
                            self.outcome = Some(outcome);
                            self.outcome_plan = Some(plan);
                            self.confirm_execute = false;
                        }
                        Reply::Saved(message) => self.message = message,
                    }
                }
            }
        }
    }
    fn query(&mut self, cursor: String) {
        let tab = &self.tabs[self.active];
        self.send(tab.id, Work::Page(tab.filter.clone(), 50, cursor));
    }
    fn open_tab(&mut self, source: String, schema: String, table: String) {
        let title = if table.is_empty() {
            schema.clone()
        } else {
            format!("{schema}.{table}")
        };
        let id = self.next_id;
        self.next_id += 1;
        self.tabs.push(Tab {
            id,
            title,
            filter: Filter {
                source,
                schema,
                table,
                ..Default::default()
            },
            ..Default::default()
        });
        self.active = self.tabs.len() - 1;
        self.view = View::Events;
        self.query(String::new());
    }
    fn options(&self) -> Options {
        Options {
            reverse: self.view == View::Restore,
            allow_partial: self.allow_partial,
            continue_on_error: self.continue_on_error,
            mapping: self.config.schema_mapping.clone(),
        }
    }
    fn prepare(&mut self) {
        self.plan = None;
        self.outcome = None;
        self.outcome_plan = None;
        self.sql.clear();
        self.confirm_execute = false;
        self.send(
            0,
            Work::Prepare(self.operation_filter.clone(), self.options()),
        );
    }
    fn event_ui(&mut self, ui: &mut egui::Ui) {
        ui.horizontal_wrapped(|ui| {
            for (i, tab) in self.tabs.iter().enumerate() {
                if ui.selectable_label(self.active == i, &tab.title).clicked() {
                    self.active = i;
                }
            }
            if ui.button("+").clicked() {
                let id = self.next_id;
                self.next_id += 1;
                self.tabs.push(Tab {
                    id,
                    title: format!("Events {}", self.tabs.len() + 1),
                    ..Default::default()
                });
                self.active = self.tabs.len() - 1;
            }
            if self.tabs.len() > 1 && ui.button("Close tab").clicked() {
                self.tabs.remove(self.active);
                self.active = self.active.min(self.tabs.len() - 1);
            }
        });
        let old = self.tabs[self.active].filter.clone();
        filter_ui(ui, &mut self.tabs[self.active].filter);
        if old != self.tabs[self.active].filter {
            self.tabs[self.active].pending = 0;
            self.tabs[self.active].detail = None;
            self.tabs[self.active].back.clear();
            self.tabs[self.active].page = Page::default();
        }
        ui.horizontal(|ui| {
            if ui
                .add_enabled(!self.busy, egui::Button::new("Refresh"))
                .clicked()
            {
                self.tabs[self.active].back.clear();
                self.query(String::new());
            }
            if ui
                .add_enabled(
                    !self.busy && !self.tabs[self.active].back.is_empty(),
                    egui::Button::new("Previous"),
                )
                .clicked()
            {
                let cursor = self.tabs[self.active].back.pop().unwrap();
                self.query(cursor);
            }
            if ui
                .add_enabled(
                    !self.busy && !self.tabs[self.active].page.next_cursor.is_empty(),
                    egui::Button::new("Next"),
                )
                .clicked()
            {
                let current = self.tabs[self.active].page.cursor.clone();
                let next = self.tabs[self.active].page.next_cursor.clone();
                if self.tabs[self.active].back.len() < 128 {
                    self.tabs[self.active].back.push(current);
                }
                self.query(next);
            }
            ui.label(format!(
                "{} events · high-water {}",
                self.tabs[self.active].page.events.len(),
                self.tabs[self.active].page.high_water
            ));
            if ui
                .add_enabled(
                    !self.busy && self.tabs[self.active].detail.is_some(),
                    egui::Button::new("Preview restore"),
                )
                .clicked()
            {
                let e = &self.tabs[self.active].detail.as_ref().unwrap().event;
                self.operation_filter = Filter {
                    source: e.source.clone(),
                    event_id: e.id,
                    ..Default::default()
                };
                self.view = View::Restore;
                self.prepare();
            }
        });
        let mut selected = None;
        let tab = &self.tabs[self.active];
        egui::ScrollArea::horizontal().show(ui, |ui| {
            ui.set_min_width(850.0);
            TableBuilder::new(ui)
                .striped(true)
                .resizable(true)
                .cell_layout(egui::Layout::left_to_right(egui::Align::Center))
                .column(Column::auto())
                .column(Column::initial(165.0))
                .column(Column::auto())
                .column(Column::initial(170.0))
                .column(Column::initial(100.0))
                .column(Column::initial(190.0))
                .column(Column::remainder())
                .header(26.0, |mut row| {
                    for title in [
                        "ID",
                        "Timestamp",
                        "Action",
                        "Schema / table",
                        "Source",
                        "Position",
                        "Key",
                    ] {
                        row.col(|ui| {
                            ui.strong(title);
                        });
                    }
                })
                .body(|body| {
                    body.rows(26.0, tab.page.events.len(), |mut row| {
                        let e = &tab.page.events[row.index()];
                        row.set_selected(tab.selected == Some(e.id));
                        row.col(|ui| {
                            if ui
                                .selectable_label(tab.selected == Some(e.id), e.id.to_string())
                                .clicked()
                            {
                                selected = Some((e.id, e.source.clone()));
                            }
                        });
                        row.col(|ui| {
                            ui.label(&e.timestamp);
                        });
                        row.col(|ui| {
                            ui.colored_label(action_color(&e.action), &e.action);
                        });
                        row.col(|ui| {
                            ui.label(format!("{}.{}", e.schema, e.table));
                        });
                        row.col(|ui| {
                            ui.label(clip(&e.source, 80));
                        });
                        row.col(|ui| {
                            ui.label(format!("{}:{} / {}", e.file, e.start, e.row_index));
                        });
                        row.col(|ui| {
                            ui.label(clip(&e.pk, 120));
                        });
                    });
                });
        });
        if let Some((id, source)) = selected {
            self.tabs[self.active].selected = Some(id);
            self.tabs[self.active].detail = None;
            let owner = self.tabs[self.active].id;
            self.send(owner, Work::Detail(id, source));
        }
    }
    fn operation_ui(&mut self, ui: &mut egui::Ui) {
        let reverse = self.view == View::Restore;
        ui.heading(if reverse {
            "Restore — undo source changes"
        } else {
            "Recover — replay source changes"
        });
        let old = (
            self.operation_filter.clone(),
            self.allow_partial,
            self.continue_on_error,
        );
        filter_ui(ui, &mut self.operation_filter);
        ui.horizontal(|ui| {
            ui.checkbox(&mut self.allow_partial, "Allow partial transactions");
            ui.checkbox(
                &mut self.continue_on_error,
                "Continue after confirmed rollback",
            );
        });
        if old
            != (
                self.operation_filter.clone(),
                self.allow_partial,
                self.continue_on_error,
            )
        {
            self.plan = None;
            self.sql.clear();
            self.outcome = None;
            self.outcome_plan = None;
            self.confirm_execute = false;
        }
        ui.horizontal(|ui| {
            if ui
                .add_enabled(!self.busy, egui::Button::new("Preview SQL"))
                .clicked()
            {
                self.prepare();
            }
            if ui
                .add_enabled(
                    !self.busy && self.plan.as_ref().is_some_and(|p| !p.events.is_empty()),
                    egui::Button::new("Execute…"),
                )
                .clicked()
            {
                self.confirm_execute = true;
            }
            if let Some(plan) = &self.plan {
                ui.label(format!(
                    "{} events · {} transactions",
                    plan.events.len(),
                    plan.groups.len()
                ));
            }
        });
        ui.horizontal(|ui| {
            ui.label("SQL file");
            ui.text_edit_singleline(&mut self.output);
            if ui
                .add_enabled(
                    !self.busy && self.plan.is_some() && !self.output.is_empty(),
                    egui::Button::new("Save SQL"),
                )
                .clicked()
            {
                self.send(
                    0,
                    Work::Export(self.plan.as_ref().unwrap().clone(), self.output.clone()),
                );
            }
        });
        if let Some(outcome) = &self.outcome {
            ui.label(format!(
                "Applied: {} · committed: {} · rolled back: {} · unknown: {}",
                outcome.report.applied,
                outcome.report.committed,
                outcome.report.rolled_back,
                outcome.report.unknown
            ));
            for g in &outcome.report.groups {
                ui.label(format!(
                    "{}: {} ({}/{}) {}",
                    clip(&g.transaction_id, 16),
                    g.status,
                    g.applied,
                    g.selected,
                    g.reason
                ));
            }
            ui.horizontal(|ui| {
                ui.label("Report file");
                ui.text_edit_singleline(&mut self.report_path);
                if ui
                    .add_enabled(
                        !self.busy && !self.report_path.is_empty(),
                        egui::Button::new("Save report"),
                    )
                    .clicked()
                {
                    self.send(
                        0,
                        Work::Report(
                            self.outcome_plan.as_ref().unwrap().clone(),
                            self.outcome.as_ref().unwrap().clone(),
                            self.report_path.clone(),
                        ),
                    );
                }
            });
        }
        egui::ScrollArea::both().show(ui, |ui| {
            ui.add(
                egui::TextEdit::multiline(&mut self.sql)
                    .font(egui::TextStyle::Monospace)
                    .desired_width(f32::INFINITY)
                    .interactive(false),
            );
        });
    }
    fn scan_ui(&mut self, ui: &mut egui::Ui) {
        ui.heading("Scan binlog folder");
        field(ui, "Folder", &mut self.folder);
        field(ui, "Source ID", &mut self.source);
        field(ui, "Historical metadata", &mut self.metadata);
        ui.checkbox(&mut self.clear, "Rebuild selected files atomically (clear)");
        ui.horizontal(|ui| {
            ui.label("Batch rows");
            ui.add(egui::DragValue::new(&mut self.config.scan.batch_rows).range(1..=100000));
            ui.label("Batch MiB");
            ui.add(egui::DragValue::new(&mut self.config.scan.batch_bytes_mb).range(1..=64));
        });
        ui.label("Files in one source are scanned in order. Pending trailing events resume on the next scan.");
        if ui
            .add_enabled(
                !self.busy && !self.folder.is_empty(),
                egui::Button::new("Start scan"),
            )
            .clicked()
        {
            self.send(
                0,
                Work::Scan(
                    self.folder.clone(),
                    self.source.clone(),
                    self.clear,
                    self.metadata.clone(),
                ),
            );
        }
        egui::ScrollArea::vertical().show(ui, |ui| {
            for (file, result) in &self.scan_results {
                ui.label(format!(
                    "{file}: {} new · {}",
                    result.added,
                    if result.pending {
                        "pending"
                    } else if result.unchanged {
                        "unchanged"
                    } else {
                        "complete"
                    }
                ));
            }
        });
    }
    fn settings_ui(&mut self, ui: &mut egui::Ui) {
        let original = serde_json::to_vec(&self.config).unwrap_or_default();
        ui.heading("Settings");
        field(ui, "MySQL host", &mut self.config.mysql.host);
        ui.horizontal(|ui| {
            ui.label("Port");
            ui.add(egui::DragValue::new(&mut self.config.mysql.port).range(1..=65535));
        });
        field(ui, "User", &mut self.config.mysql.user);
        ui.horizontal(|ui| {
            ui.label("Password");
            ui.add(egui::TextEdit::singleline(&mut self.config.mysql.password).password(true));
        });
        field(ui, "Database", &mut self.config.mysql.database);
        field(ui, "SQLite index", &mut self.config.sqlite.path);
        field(ui, "Historical metadata", &mut self.config.metadata_file);
        ui.separator();
        ui.strong("Schema mapping");
        let mut remove = None;
        for (source, target) in &self.config.schema_mapping {
            ui.horizontal(|ui| {
                ui.label(format!("{source} → {target}"));
                if ui.small_button("Remove").clicked() {
                    remove = Some(source.clone());
                }
            });
        }
        if let Some(source) = remove {
            self.config.schema_mapping.remove(&source);
        }
        field(ui, "Source schema", &mut self.mapping_source);
        field(ui, "Target schema", &mut self.mapping_target);
        if ui.button("Add mapping").clicked()
            && !self.mapping_source.is_empty()
            && !self.mapping_target.is_empty()
        {
            self.config
                .schema_mapping
                .insert(self.mapping_source.clone(), self.mapping_target.clone());
            self.plan = None;
            self.sql.clear();
        }
        if ui
            .add_enabled(!self.busy, egui::Button::new("Save settings"))
            .clicked()
        {
            self.send(0, Work::Save(self.config.clone(), self.config_path.clone()));
        }
        ui.label(
            "Changes to the connection or schema mapping require a new preview before execution.",
        );
        if serde_json::to_vec(&self.config).unwrap_or_default() != original {
            self.plan = None;
            self.sql.clear();
            self.confirm_execute = false;
        }
    }
}
impl Drop for Desktop {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
    }
}
impl eframe::App for Desktop {
    fn update(&mut self, ctx: &egui::Context, _: &mut eframe::Frame) {
        self.render(ctx);
    }
}
impl Desktop {
    pub fn render(&mut self, ctx: &egui::Context) {
        self.receive();
        if self.busy {
            ctx.request_repaint_after(std::time::Duration::from_millis(100));
        }
        if ctx.input(|i| i.key_pressed(egui::Key::Escape)) && self.busy {
            self.cancel.store(true, Ordering::Relaxed);
        }
        if ctx.input(|i| i.key_pressed(egui::Key::F5)) && !self.busy && self.view == View::Events {
            self.tabs[self.active].back.clear();
            self.query(String::new());
        }
        egui::TopBottomPanel::top("toolbar").show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.heading("Binlog Explorer");
                ui.separator();
                ui.label("Index");
                if ui
                    .add_enabled(
                        !self.busy,
                        egui::TextEdit::singleline(&mut self.index).desired_width(300.0),
                    )
                    .changed()
                {
                    self.navigator.clear();
                    self.plan = None;
                    self.sql.clear();
                    self.outcome = None;
                    self.outcome_plan = None;
                    self.confirm_execute = false;
                    for t in &mut self.tabs {
                        t.page = Page::default();
                        t.detail = None;
                        t.selected = None;
                        t.back.clear();
                        t.pending = 0;
                    }
                }
                if ui
                    .add_enabled(!self.busy, egui::Button::new("Open index"))
                    .clicked()
                {
                    self.send(0, Work::Load);
                    for t in &mut self.tabs {
                        t.page = Page::default();
                        t.detail = None;
                        t.back.clear();
                    }
                }
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    egui::widgets::global_theme_preference_buttons(ui);
                });
            });
            ui.horizontal(|ui| {
                for (view, label) in [
                    (View::Events, "Events"),
                    (View::Restore, "Restore"),
                    (View::Recover, "Recover"),
                    (View::Scan, "Scan"),
                    (View::Settings, "Settings"),
                ] {
                    if ui.selectable_label(self.view == view, label).clicked() {
                        if self.view != view && matches!(view, View::Restore | View::Recover) {
                            self.plan = None;
                            self.sql.clear();
                            self.outcome = None;
                            self.outcome_plan = None;
                        }
                        self.view = view;
                    }
                }
            });
        });
        egui::TopBottomPanel::bottom("status").show(ctx, |ui| {
            ui.horizontal(|ui| {
                if self.busy {
                    ui.spinner();
                    if ui.button("Cancel").clicked() {
                        self.cancel.store(true, Ordering::Relaxed);
                    }
                }
                ui.label(RichText::new(&self.message).color(if self.error {
                    Color32::LIGHT_RED
                } else {
                    ui.visuals().text_color()
                }));
            });
        });
        egui::SidePanel::left("navigator")
            .resizable(true)
            .default_width(230.0)
            .show(ctx, |ui| {
                ui.heading("Database Navigator");
                let mut tree = BTreeMap::<&str, BTreeMap<&str, Vec<&str>>>::new();
                for (source, schema, table) in &self.navigator {
                    tree.entry(source)
                        .or_default()
                        .entry(schema)
                        .or_default()
                        .push(table);
                }
                let mut open = None;
                egui::ScrollArea::vertical().show(ui, |ui| {
                    for (source, schemas) in tree {
                        egui::CollapsingHeader::new(if source.is_empty() {
                            "Legacy source"
                        } else {
                            source
                        })
                        .default_open(true)
                        .show(ui, |ui| {
                            for (schema, tables) in schemas {
                                egui::CollapsingHeader::new(schema).show(ui, |ui| {
                                    for table in tables {
                                        if ui.selectable_label(false, table).clicked() {
                                            open =
                                                Some((source.into(), schema.into(), table.into()));
                                        }
                                    }
                                });
                            }
                        });
                    }
                });
                if let Some((s, db, t)) = open {
                    self.open_tab(s, db, t);
                }
            });
        if self.view == View::Events {
            egui::TopBottomPanel::bottom("event_detail").resizable(true).default_height(220.0).show(ctx, |ui| {
                ui.heading("Event details");
                if let Some(detail) = &self.tabs[self.active].detail {
                    let e = &detail.event;
                    ui.label(format!("{} · {}:{} row {} · transaction {} ordinal {}",e.action,e.file,e.start,e.row_index,clip(&e.transaction_id,32),e.ordinal));
                    ui.label(format!("{} · snapshot {} / {} · {}",detail.transaction,e.snapshot_id,e.origin,e.metadata_status));
                    ui.monospace(format!("Before key: {} · After key: {}",clip(&e.before_key,4096),clip(&e.after_key,4096)));
                    egui::ScrollArea::both().show(ui, |ui| {
                        egui::Grid::new("diff").striped(true).min_col_width(150.0).show(ui,|ui| {
                            ui.strong("Column");ui.strong("Type / charset");ui.strong("Before");ui.strong("After");ui.end_row();
                            for d in &detail.differences {
                                ui.label(RichText::new(&d.column).color(if d.changed {Color32::YELLOW} else {ui.visuals().text_color()}));
                                ui.label(detail.column_types.get(&d.column).map(String::as_str).unwrap_or("unknown"));
                                ui.monospace(&d.before);ui.monospace(&d.after);ui.end_row();
                            }
                        });
                    });
                } else { ui.label("Select an event to inspect before/after values and source transaction."); }
            });
        }
        egui::CentralPanel::default().show(ctx, |ui| match self.view {
            View::Events => self.event_ui(ui),
            View::Restore | View::Recover => self.operation_ui(ui),
            View::Scan => self.scan_ui(ui),
            View::Settings => self.settings_ui(ui),
        });
        if self.confirm_execute {
            egui::Window::new("Confirm execution")
                .collapsible(false)
                .resizable(false)
                .show(ctx, |ui| {
                    if let Some(plan) = &self.plan {
                        ui.label(format!(
                            "Apply {} events in {} transactions to {}:{} / {}?",
                            plan.events.len(),
                            plan.groups.len(),
                            self.config.mysql.host,
                            self.config.mysql.port,
                            self.config.mysql.database
                        ));
                        ui.label(
                            "Review the SQL preview and target schema mapping before applying.",
                        );
                        ui.horizontal(|ui| {
                            if ui
                                .add_enabled(!self.busy, egui::Button::new("Apply to target"))
                                .clicked()
                            {
                                self.send(0, Work::Execute(self.plan.as_ref().unwrap().clone()));
                                self.confirm_execute = false;
                            }
                            if ui.button("Cancel").clicked() {
                                self.confirm_execute = false;
                            }
                        });
                    }
                });
        }
    }
}
fn field(ui: &mut egui::Ui, label: &str, value: &mut String) {
    ui.horizontal(|ui| {
        ui.label(label);
        ui.add(egui::TextEdit::singleline(value).desired_width(220.0));
    });
}
fn filter_ui(ui: &mut egui::Ui, f: &mut Filter) {
    egui::Grid::new("filters").num_columns(4).show(ui, |ui| {
        for (index, (label, value)) in [
            ("Source", &mut f.source),
            ("Schema", &mut f.schema),
            ("Table", &mut f.table),
            ("Action", &mut f.action),
            ("From", &mut f.from),
            ("To", &mut f.to),
            ("PK", &mut f.pk),
            ("Typed key", &mut f.key),
        ]
        .into_iter()
        .enumerate()
        {
            ui.label(label);
            ui.add(egui::TextEdit::singleline(value).desired_width(180.0));
            if index % 2 == 1 {
                ui.end_row();
            }
        }
        ui.label("Event ID");
        ui.add(egui::DragValue::new(&mut f.event_id).range(0..=i64::MAX));
    });
    f.action = f.action.to_uppercase();
}
fn action_color(action: &str) -> Color32 {
    match action {
        "INSERT" => Color32::LIGHT_GREEN,
        "DELETE" => Color32::LIGHT_RED,
        "UPDATE" => Color32::YELLOW,
        _ => Color32::GRAY,
    }
}
fn clip(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.into();
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{} … (display truncated)", &text[..end])
}
#[derive(Default)]
struct PreviewBuffer {
    bytes: Vec<u8>,
    truncated: bool,
}
impl std::io::Write for PreviewBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let n = bytes
            .len()
            .min((256 * 1024usize).saturating_sub(self.bytes.len()));
        self.bytes.extend_from_slice(&bytes[..n]);
        self.truncated |= n < bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stale_page_cannot_replace_a_changed_tab_filter() {
        let dir = tempfile::tempdir().unwrap();
        let index = dir.path().join("absent.db");
        let mut config = Config::default();
        config.normalize().unwrap();
        let mut app = Desktop::new(
            config,
            dir.path().join("config.yaml"),
            index.clone(),
            String::new(),
            String::new(),
            None,
        );
        app.tabs[0].pending = 7;
        app.tabs[0].filter.table = "new_scope".into();
        let (sender, receiver) = mpsc::sync_channel(1);
        app.rx = receiver;
        sender
            .send(Message {
                id: 7,
                owner: 1,
                index: index.clone(),
                result: Ok(Reply::Page(
                    Filter::default(),
                    Page {
                        high_water: 42,
                        ..Default::default()
                    },
                )),
            })
            .unwrap();
        app.receive();
        assert_eq!(app.tabs[0].page.high_water, 0);
        sender
            .send(Message {
                id: 7,
                owner: 1,
                index,
                result: Ok(Reply::Page(
                    app.tabs[0].filter.clone(),
                    Page {
                        high_water: 42,
                        ..Default::default()
                    },
                )),
            })
            .unwrap();
        app.receive();
        assert_eq!(app.tabs[0].page.high_water, 42);
    }
}
