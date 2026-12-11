use crate::{
    config::Config,
    executor,
    metadata::History,
    model::{Event, Filter},
    operations::{Options, Plan},
    parser::{self, ScanOptions},
    rowdata, sqlgen,
    store::{Store, parse_time},
};
use anyhow::{Result, bail, ensure};
use clap::{Args, Parser, Subcommand};
use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
};
#[derive(Parser)]
#[command(
    name = "binlog-explorer-rust",
    version,
    about = "MySQL binlog investigation and native desktop"
)]
pub struct Cli {
    #[arg(long, global = true, default_value = "config.yaml")]
    config: PathBuf,
    #[arg(long, global = true)]
    index: Option<PathBuf>,
    #[arg(long, global = true, default_value = "")]
    dsn: String,
    #[arg(long, global = true, default_value = "")]
    source_id: String,
    #[command(subcommand)]
    command: Command,
}
#[derive(Clone, Args, Default)]
struct Filters {
    #[arg(long, default_value = "")]
    schema: String,
    #[arg(long, default_value = "")]
    table: String,
    #[arg(long, default_value = "")]
    action: String,
    #[arg(long, default_value = "")]
    from: String,
    #[arg(long, default_value = "")]
    to: String,
    #[arg(long, default_value_t = 0)]
    event_id: i64,
}
impl Filters {
    fn filter(&self, source: &str) -> Result<Filter> {
        Ok(Filter {
            source: source.trim().into(),
            schema: self.schema.clone(),
            table: self.table.clone(),
            action: self.action.to_uppercase(),
            from: parse_time(&self.from)?,
            to: parse_time(&self.to)?,
            event_id: self.event_id,
            ..Default::default()
        })
    }
}
#[derive(Args)]
struct Operation {
    #[arg(long)]
    allow_partial_transactions: bool,
    #[arg(long)]
    continue_on_error: bool,
    #[arg(long)]
    report: Option<PathBuf>,
    #[arg(long)]
    output: Option<PathBuf>,
}
#[derive(Subcommand)]
enum Command {
    List {
        #[command(flatten)]
        filters: Filters,
        #[arg(long)]
        limit: Option<usize>,
        #[arg(long, default_value_t = 0)]
        page_size: usize,
        #[arg(long, default_value = "")]
        cursor: String,
        #[arg(long, default_value = "")]
        pk: String,
        #[arg(long, default_value = "")]
        key: String,
        #[arg(long)]
        json: bool,
    },
    Scan {
        folder: PathBuf,
        #[arg(long)]
        clear: bool,
        #[arg(long)]
        workers: Option<i64>,
        #[arg(long)]
        metadata_file: Option<String>,
    },
    Migrate {
        #[arg(long)]
        backup: Option<PathBuf>,
    },
    Restore {
        #[command(flatten)]
        filters: Filters,
        #[arg(long,default_value_t=true,action=clap::ArgAction::Set,num_args=0..=1,default_missing_value="true")]
        dry_run: bool,
        #[command(flatten)]
        operation: Operation,
    },
    Recover {
        #[arg(long)]
        from: String,
        #[arg(long, default_value = "")]
        to: String,
        #[arg(long, default_value = "")]
        schema: String,
        #[arg(long)]
        execute: bool,
        #[command(flatten)]
        operation: Operation,
    },
    Gui,
}
impl Cli {
    pub fn run(self) -> Result<()> {
        let config = Config::load(&self.config)?;
        let index = self
            .index
            .clone()
            .unwrap_or_else(|| PathBuf::from(&config.sqlite.path));
        let cancel = AtomicBool::new(false);
        match self.command {
            Command::Gui => {
                #[cfg(feature = "desktop")]
                {
                    crate::desktop::run(config, self.config, index, self.source_id, self.dsn)?;
                }
                #[cfg(not(feature = "desktop"))]
                {
                    bail!("build with the desktop feature to use gui");
                }
            }
            Command::List {
                filters,
                limit,
                page_size,
                cursor,
                pk,
                key,
                json,
            } => {
                ensure!(
                    limit.is_none_or(|n| n <= i64::MAX as usize),
                    "invalid limit"
                );
                ensure!(
                    page_size <= 200 && filters.event_id >= 0,
                    "invalid page size/event ID"
                );
                let paged = page_size > 0 || !cursor.is_empty();
                ensure!(
                    !paged || (filters.event_id == 0 && limit.is_none()),
                    "paged summaries use --page-size/--cursor; omit --limit/--event-id"
                );
                let mut f = filters.filter(&self.source_id)?;
                f.pk = pk;
                f.key = key;
                if f.event_id > 0 {
                    ensure!(
                        f.schema.is_empty()
                            && f.table.is_empty()
                            && f.action.is_empty()
                            && f.from.is_empty()
                            && f.to.is_empty()
                            && f.pk.is_empty()
                            && f.key.is_empty()
                            && limit.is_none(),
                        "event detail only uses --event-id and --source-id"
                    );
                }
                let store = Store::open(&index, false)?;
                if f.event_id > 0 {
                    let e = store.detail(f.event_id, &f.source)?;
                    if json {
                        println!("{}", serde_json::to_string_pretty(&e)?);
                    } else {
                        if !e.transaction_id.is_empty() {
                            let t = crate::writer::load_transaction(&store, &e.transaction_id)?;
                            println!(
                                "Transaction: {} | status:{} | GTID:{} | rows:{} | ordinal:{}",
                                t.id, t.status, t.gtid, t.row_count, e.ordinal
                            );
                        }
                        for (label, key) in [("before", &e.before_key), ("after", &e.after_key)] {
                            let key = crate::metadata::key_filter(key)?;
                            if !key.is_empty() {
                                println!("Key {label} (use --key): {key}");
                            }
                        }
                        print_event(&e)?;
                    }
                } else if paged {
                    let p = store.page(&f, page_size, &cursor)?;
                    if json {
                        println!(
                            "{}",
                            serde_json::json!({"events":p.events,"cursor":p.cursor,"next_cursor":p.next_cursor,"high_water":p.high_water})
                        );
                    } else {
                        println!(
                            "{} event summaries (high-water id:{})",
                            p.events.len(),
                            p.high_water
                        );
                        for e in p.events {
                            println!(
                                "id:{}  {}  {}.{}  source:{}  {}:{} row:{}  key:{}",
                                e.id,
                                e.action,
                                e.schema,
                                e.table,
                                e.source,
                                e.file,
                                e.start,
                                e.row_index,
                                e.pk
                            );
                        }
                        println!("Page cursor: {}", p.cursor);
                        if !p.next_cursor.is_empty() {
                            println!("Next cursor: {}", p.next_cursor);
                        }
                    }
                } else {
                    let events = store.query(&f, limit.unwrap_or(50))?;
                    if json {
                        println!("{}", serde_json::to_string_pretty(&events)?);
                    } else {
                        println!("{} events found", events.len());
                        for e in events {
                            print_event(&e)?;
                        }
                    }
                }
            }
            Command::Scan {
                folder,
                clear,
                workers,
                metadata_file,
            } => {
                let workers = workers.unwrap_or(config.scan.workers);
                ensure!(workers >= 1, "workers must be positive");
                let paths = parser::files(&folder)?;
                if paths.is_empty() {
                    println!("No binlog files found");
                    return Ok(());
                }
                let source = parser::source_id(&folder, &self.source_id)?;
                let metadata = metadata_file.unwrap_or(config.metadata_file.clone());
                let history = if metadata.is_empty() {
                    None
                } else {
                    Some(History::load(Path::new(&metadata))?)
                };
                let store = Store::open(&index, true)?;
                store.require_current()?;
                // Metadata connection is only required when new rows lack supplied history.
                println!("Source: {source}; workers requested:{workers}, effective:1");
                let pool = config.metadata_pool(&self.dsn)?;
                let opts = ScanOptions {
                    source: &source,
                    clear,
                    batch_rows: config.scan.batch_rows as usize,
                    batch_bytes: config.scan.batch_bytes_mb as usize * 1048576,
                    history: history.as_ref(),
                    mapping: &config.schema_mapping,
                    cancelled: &cancel,
                    mysql_options: Some(config.mysql_options(&self.dsn)?),
                    mysql_pool: Some(&pool),
                };
                for path in paths {
                    let result = parser::scan_file(&path, &store, None, &opts, |_| {})?;
                    println!(
                        "{}: added:{} next:{} unchanged:{} pending:{}",
                        path.file_name().unwrap().to_string_lossy(),
                        result.added,
                        result.next,
                        result.unchanged,
                        result.pending
                    );
                    if result.pending {
                        break;
                    }
                }
            }
            Command::Migrate { backup } => {
                let mut store = Store::open(&index, true)?;
                if store.version == 3 {
                    println!("Index already v3");
                } else {
                    let backup = backup.unwrap_or_else(|| {
                        PathBuf::from(format!(
                            "{}.pre-v3.{}.db",
                            index.display(),
                            chrono::Utc::now().format("%Y%m%dT%H%M%S%f")
                        ))
                    });
                    store.migrate(&backup)?;
                    println!("Migrated to v3; backup: {}", backup.display());
                }
            }
            Command::Restore {
                filters,
                dry_run,
                operation,
            } => {
                let f = filters.filter(&self.source_id)?;
                run_operation(
                    &config,
                    &index,
                    &self.dsn,
                    f,
                    OperationMode::Restore { execute: !dry_run },
                    operation,
                    &cancel,
                )?;
            }
            Command::Recover {
                from,
                to,
                schema,
                execute,
                operation,
            } => {
                ensure!(!from.is_empty(), "recover requires --from");
                let f = Filter {
                    source: self.source_id.trim().into(),
                    schema,
                    from: parse_time(&from)?,
                    to: parse_time(&to)?,
                    ..Default::default()
                };
                run_operation(
                    &config,
                    &index,
                    &self.dsn,
                    f,
                    OperationMode::Recover { execute },
                    operation,
                    &cancel,
                )?;
            }
        }
        Ok(())
    }
}
enum OperationMode {
    Restore { execute: bool },
    Recover { execute: bool },
}
fn run_operation(
    config: &Config,
    index: &Path,
    dsn: &str,
    f: Filter,
    mode: OperationMode,
    op: Operation,
    cancel: &AtomicBool,
) -> Result<()> {
    let (reverse, execute) = match mode {
        OperationMode::Restore { execute } => (true, execute),
        OperationMode::Recover { execute } => (false, execute),
    };
    let store = Store::open(index, false)?;
    let mut events = store.query(&f, 0)?;
    ensure!(f.event_id == 0 || !events.is_empty(), "event ID not found");
    if events.is_empty() {
        println!("No events found");
        return Ok(());
    }
    for e in &events {
        ensure!(
            e.file_id > 0 && e.start >= 4 && e.row_index >= 0 && !e.source.is_empty(),
            "event lacks source ordering; rescan legacy index"
        );
    }
    events.sort_by(|a, b| a.order().cmp(&b.order()));
    if events.iter().all(|e| e.transaction_id.is_empty()) && !execute {
        let mut statements = Vec::new();
        if reverse {
            events.reverse();
        }
        for e in events {
            statements.push(sqlgen::generate(&e, &config.schema_mapping, reverse, false)? + ";\n");
        }
        let output = statements.concat();
        if let Some(path) = op.output {
            write_private(&path, output.as_bytes())?;
        } else {
            print!("{output}");
        }
        return Ok(());
    }
    let plan = Plan::prepare(
        &store,
        events,
        Options {
            reverse,
            allow_partial: op.allow_partial_transactions,
            continue_on_error: op.continue_on_error,
            mapping: config.schema_mapping.clone(),
        },
    )?;
    if !execute {
        let mut out = Vec::new();
        plan.write_sql(&mut out)?;
        if let Some(path) = op.output {
            write_private(&path, &out)?;
        } else {
            std::io::stdout().write_all(&out)?;
        }
        return Ok(());
    }
    if reverse {
        print!(
            "Execute restore of {} events across {} transactions? [y/N] ",
            plan.events.len(),
            plan.groups.len()
        );
        std::io::stdout().flush()?;
        let mut reply = String::new();
        std::io::stdin().read_line(&mut reply)?;
        if !matches!(reply.trim().to_lowercase().as_str(), "y" | "yes") {
            println!("Cancelled");
            return Ok(());
        }
    }
    let mut report_file = op
        .report
        .as_ref()
        .map(|path| open_private(path))
        .transpose()?;
    plan.revalidate(&store)?;
    let outcome = executor::execute(&plan, config.mysql_options(dsn)?, cancel, |r| {
        eprintln!(
            "transaction:{} status:{} applied:{}",
            r.transaction_id, r.status, r.applied
        )
    });
    println!(
        "applied:{} committed:{} rolled_back:{} unknown:{}",
        outcome.report.applied,
        outcome.report.committed,
        outcome.report.rolled_back,
        outcome.report.unknown
    );
    if let Some(file) = report_file.as_mut() {
        file.write_all(&serde_json::to_vec_pretty(&serde_json::json!({"summary":outcome.report,"events":event_results(&plan,&outcome.report)}))?)?;
        file.sync_all()?;
    }
    if let Some(error) = outcome.error {
        bail!(error);
    }
    Ok(())
}
pub fn event_results(plan: &Plan, report: &executor::Report) -> Vec<serde_json::Value> {
    plan.ordered_groups().into_iter().flat_map(|g| {
        let result=report.groups.iter().find(|r|r.transaction_id==g.transaction.id);
        plan.ordered_events(g).into_iter().enumerate().map(move |(n,e)| {
            let mut status="not_run";
            let mut reason=None;
            if let Some(r)=result {
                if r.status=="committed" { status="committed"; }
                else if n<r.staged { status=&r.status; }
                if r.failed_event_id==e.id { status=&r.status; reason=Some(&r.reason); }
            }
            let mut out=serde_json::json!({"transaction_id":g.transaction.id,"event_id":e.id,"ordinal":e.ordinal,"status":status});
            if let Some(reason)=reason { if !reason.is_empty() { out["reason"]=reason.clone().into(); } }
            out
        })
    }).collect()
}
pub fn write_private(path: &Path, data: &[u8]) -> Result<()> {
    let mut file = open_private(path)?;
    file.write_all(data)?;
    file.sync_all()?;
    Ok(())
}
pub(crate) fn open_private(path: &Path) -> Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    Ok(options.open(path)?)
}
fn print_event(e: &Event) -> Result<()> {
    println!(
        "id:{} {} {}.{} {} source:{} {}:{} row:{}",
        e.id, e.action, e.schema, e.table, e.timestamp, e.source, e.file, e.start, e.row_index
    );
    let before = if e.before.is_empty() {
        Default::default()
    } else {
        rowdata::decode(&e.before, e.encoding)?
    };
    let after = if e.after.is_empty() {
        Default::default()
    } else {
        rowdata::decode(&e.after, e.encoding)?
    };
    for d in rowdata::diff(&before, &after, e.action == "UPDATE") {
        println!("  {}: {} → {}", d.column, d.before, d.after);
    }
    Ok(())
}
