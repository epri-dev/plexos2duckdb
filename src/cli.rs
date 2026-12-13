use std::time::{Duration, Instant};

use clap::{CommandFactory, Parser, Subcommand, ValueEnum};
use clap_complete::{Generator, Shell, generate};
use color_eyre::{Result, eyre::eyre};
use console::Term;
use ctrlc;
use indicatif::{MultiProgress, ProgressBar, ProgressDrawTarget, ProgressStyle};
use owo_colors::OwoColorize;
use serde::Serialize;

#[derive(Parser)]
#[command(author, version = plexos2duckdb::utils::version(), about, long_about = None)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    /// Convert a PLEXOS solution file to DuckDB
    Convert(ConvertArgs),
    /// Summarize a PLEXOS solution without creating a database
    PrintSummary(PrintSummaryArgs),
    /// Show operational metadata from a generated DuckDB database
    Inspect(InspectArgs),
    /// Generate shell completion scripts
    #[command(name = "generate-shell-completions")]
    Completions(CompletionsArgs),
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
pub enum OutputFormat {
    Text,
    Json,
}

#[derive(Parser, Debug)]
pub struct ConvertArgs {
    /// Path to the PLEXOS solution file or folder (either XML or ZIP containing XML, or solution folder)
    #[arg(short, long)]
    pub input: std::path::PathBuf,
    /// Path to the output DuckDB file (leave empty to use the same name as input)
    #[arg(short, long)]
    pub output: Option<std::path::PathBuf>,
    /// Replace an existing output DuckDB file only after conversion succeeds
    #[arg(long, default_value_t = false)]
    pub force: bool,
    /// Disable progress bar output
    #[arg(long, default_value_t = false)]
    pub no_progress_bar: bool,
    /// Number of threads to use when writing time series data tables
    #[arg(long)]
    pub n_threads: Option<std::num::NonZeroUsize>,
    /// Regex matched against generated data table names; defaults to all tables
    #[arg(long)]
    pub table_name_pattern: Option<String>,
    /// Store named Hive Parquet partitions under a new run directory here (relative to the output database)
    #[arg(long)]
    pub external_data_parquet_dir: Option<std::path::PathBuf>,
    /// Output format for diagnostics and results
    #[arg(long = "format-diagnostics", value_enum, default_value_t = OutputFormat::Text)]
    pub format_diagnostics: OutputFormat,
}

#[derive(Parser, Debug)]
pub struct PrintSummaryArgs {
    /// Path to the PLEXOS solution XML, ZIP, or a folder containing one solution ZIP
    #[arg(short, long)]
    pub input: std::path::PathBuf,
    /// Disable progress bar output
    #[arg(long, default_value_t = false)]
    pub no_progress_bar: bool,
    /// Output format for the source summary
    #[arg(long = "format-diagnostics", value_enum, default_value_t = OutputFormat::Text)]
    pub format_diagnostics: OutputFormat,
}

#[derive(Parser, Debug)]
pub struct InspectArgs {
    /// Path to a generated DuckDB database
    #[arg(short, long)]
    pub input: std::path::PathBuf,
    /// Output format for inspected metadata and inventory
    #[arg(long = "format-diagnostics", value_enum, default_value_t = OutputFormat::Text)]
    pub format_diagnostics: OutputFormat,
}

#[derive(Parser, Debug)]
pub struct CompletionsArgs {
    /// Shell to generate completion script for
    #[arg(value_enum)]
    pub shell: Shell,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct DatabaseMetadata {
    database: String,
    converter_version: String,
    source_file: String,
    model_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct TableInventoryRow {
    schema: String,
    table: String,
    kind: String,
    row_count: String,
}

#[derive(Debug, Serialize)]
struct ConvertJsonEnvelope {
    timestamp: String,
    #[serde(flatten)]
    event: ConvertJsonEvent,
}

#[derive(Debug, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum ConvertJsonEvent {
    Status {
        message: String,
    },
    DataTableStart {
        index: usize,
        total: usize,
        table_name: String,
        keys: usize,
    },
    DataTableEnd,
    DataWriteStart {
        rows: u64,
        partitions: usize,
        workers: usize,
    },
    DataWorkerTableStart {
        worker_id: usize,
        index: usize,
        table_name: String,
        keys: usize,
        rows: u64,
    },
    DataWorkerTableProgress {
        worker_id: usize,
        index: usize,
        rows: u64,
    },
    DataWorkerTableEnd {
        worker_id: usize,
        index: usize,
        rows: u64,
    },
    DataWorkerFinished {
        worker_id: usize,
        completed: usize,
    },
    DataMergeTableStart {
        index: usize,
        total: usize,
        table_name: String,
    },
    DataMergeTableEnd {
        index: usize,
        total: usize,
    },
    Completed {
        output: String,
    },
}

#[derive(Debug, Serialize)]
struct SolutionSummaryJsonOutput<'a> {
    input: String,
    model_name: &'a str,
    counts: std::collections::BTreeMap<&'static str, usize>,
}

#[derive(Debug, Serialize)]
struct InspectJsonOutput {
    metadata: DatabaseMetadata,
    inventory: Vec<TableInventoryRow>,
}

fn print_json<T: Serialize>(value: &T) -> Result<()> {
    println!("{}", serde_json::to_string(value)?);
    Ok(())
}

fn print_convert_json_event(event: ConvertJsonEvent) -> Result<()> {
    print_json(&ConvertJsonEnvelope {
        timestamp: chrono::Utc::now().to_rfc3339(),
        event,
    })
}

fn resolve_input_path(input: &std::path::Path) -> Result<std::path::PathBuf> {
    let path = if input.is_file() {
        let ext = input
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.to_ascii_lowercase());

        match ext.as_deref() {
            Some("zip") | Some("xml") => input.to_path_buf(),
            _ => return Err(eyre!("Input file must have .zip or .xml extension")),
        }
    } else if input.is_dir() {
        let mut zip_files = std::fs::read_dir(input)?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| {
                p.extension()
                    .map_or(false, |ext| ext.eq_ignore_ascii_case("zip"))
            })
            .collect::<Vec<_>>();

        if zip_files.len() == 1 {
            zip_files.remove(0)
        } else if zip_files.is_empty() {
            return Err(eyre!("No .zip files found in directory"));
        } else {
            return Err(eyre!("Multiple .zip files found in directory"));
        }
    } else {
        return Err(eyre!(
            "Path is neither a file nor a directory: {}",
            input.display()
        ));
    };
    if !path.exists() {
        return Err(eyre!(
            "File or directory does not exist: {}",
            input.display()
        ));
    }
    Ok(path)
}

fn read_solution(
    input_path: &std::path::Path,
    report: &mut dyn FnMut(&str),
) -> Result<plexos2duckdb::SolutionDataset> {
    let dataset = plexos2duckdb::SolutionDataset::default();
    match input_path.extension().and_then(|ext| ext.to_str()) {
        Some(ext) if ext.eq_ignore_ascii_case("zip") => {
            dataset.with_zip_file_with_progress(input_path, report)
        },
        Some(ext) if ext.eq_ignore_ascii_case("xml") => {
            dataset.with_xml_file_with_progress(input_path, report)
        },
        _ => Err(eyre!("Input file must have .zip or .xml extension")),
    }
}

fn resolve_output_path(
    input: &std::path::Path,
    output: Option<std::path::PathBuf>,
    force: bool,
) -> Result<std::path::PathBuf> {
    let output_path = if let Some(output_path) = output {
        output_path
    } else {
        input.with_extension("duckdb")
    };
    let output_path = if output_path.extension().is_none() {
        output_path.with_extension("duckdb")
    } else {
        output_path
    };
    ensure_output_is_not_input(&output_path, input)?;
    plexos2duckdb::validate_duckdb_output_path(&output_path)
        .map_err(|err| eyre!("{err} with `--output`"))?;
    // Fail fast on a known collision, but leave the destination untouched until publication.
    if !force && output_path.try_exists()? {
        return Err(eyre!(
            "Output file already exists: \"{}\". Re-run with `--force` to overwrite it",
            output_path.display().to_string().bold()
        ));
    }
    Ok(output_path)
}

fn ensure_output_is_not_input(output: &std::path::Path, input: &std::path::Path) -> Result<()> {
    use plexos2duckdb::utils::FileIdentity;
    if let Some(destination) = FileIdentity::of_path(output)?
        && FileIdentity::of_path(input)?.as_ref() == Some(&destination)
    {
        return Err(eyre!(
            "Output path {output:?} refers to the input file {input:?}. Choose a different output path."
        ));
    }
    Ok(())
}

fn quote_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn metadata_value(
    metadata: &std::collections::HashMap<String, String>,
    key: &str,
) -> Result<String> {
    metadata
        .get(key)
        .cloned()
        .ok_or_else(|| eyre!("Missing metadata key in main.plexos2duckdb: {key}"))
}

fn load_database_metadata(con: &duckdb::Connection) -> Result<DatabaseMetadata> {
    let mut stmt = con.prepare("SELECT key, value FROM main.plexos2duckdb")?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?.unwrap_or_default(),
        ))
    })?;

    let mut metadata = std::collections::HashMap::new();
    for row in rows {
        let (key, value) = row?;
        metadata.insert(key, value);
    }

    Ok(DatabaseMetadata {
        database: String::new(),
        converter_version: metadata_value(&metadata, "plexos2duckdb_version")?,
        source_file: metadata_value(&metadata, "plexos_file")?,
        model_name: metadata_value(&metadata, "model_name")?,
    })
}

fn load_table_inventory(con: &duckdb::Connection) -> Result<Vec<TableInventoryRow>> {
    let mut stmt = con.prepare(
        "
        SELECT table_schema, table_name, table_type
        FROM information_schema.tables
        WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
        ORDER BY table_schema, table_name
        ",
    )?;
    let tables = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;

    let mut inventory = Vec::new();
    for table in tables {
        let (schema, table_name, table_type) = table?;
        let kind = if table_type == "BASE TABLE" {
            "table"
        } else {
            "view"
        }
        .to_string();
        let row_count = if table_type == "BASE TABLE" {
            let sql = format!(
                "SELECT COUNT(*) FROM {}.{}",
                quote_ident(&schema),
                quote_ident(&table_name)
            );
            let count: i64 = con.query_row(&sql, [], |row| row.get(0))?;
            count.to_string()
        } else {
            "-".to_string()
        };
        inventory.push(TableInventoryRow {
            schema,
            table: table_name,
            kind,
            row_count,
        });
    }

    Ok(inventory)
}

fn print_table<const N: usize>(headers: [&str; N], rows: &[[&str; N]]) {
    let mut widths = headers.map(console::measure_text_width);
    for row in rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(console::measure_text_width(cell));
        }
    }

    for row in std::iter::once(&headers).chain(rows) {
        for (column, cell) in row.iter().enumerate() {
            if column > 0 {
                print!("  ");
            }
            if column + 1 == N {
                print!("{cell}");
            } else {
                print!(
                    "{}",
                    console::pad_str(cell, widths[column], console::Alignment::Left, None)
                );
            }
        }
        println!();
    }
}

fn print_solution_summary(args: PrintSummaryArgs) -> Result<()> {
    let input_path = resolve_input_path(&args.input)?;
    // Keep progress on stderr so stdout contains only the requested summary.
    let show_progress = args.format_diagnostics == OutputFormat::Text && !args.no_progress_bar;
    let spinner = show_progress.then(ProgressBar::new_spinner);
    if let Some(spinner) = &spinner {
        spinner.set_style(ProgressStyle::with_template("{spinner:.green} {msg}")?);
        spinner.enable_steady_tick(Duration::from_millis(120));
    }
    let dataset = read_solution(&input_path, &mut |message| {
        if let Some(spinner) = &spinner {
            spinner.set_message(message.to_owned());
        }
    });
    if let Some(spinner) = spinner {
        spinner.finish_and_clear();
    }
    let dataset = dataset?;

    match args.format_diagnostics {
        OutputFormat::Json => print_json(&SolutionSummaryJsonOutput {
            input: input_path.display().to_string(),
            model_name: dataset.model_name(),
            counts: dataset.summary_counts().collect(),
        }),
        OutputFormat::Text => {
            dataset.print_summary();
            Ok(())
        },
    }
}

fn inspect_database(args: InspectArgs) -> Result<()> {
    if !args.input.exists() {
        return Err(eyre!(
            "DuckDB file does not exist: {}",
            args.input.display()
        ));
    }
    let config = duckdb::Config::default().access_mode(duckdb::AccessMode::ReadOnly)?;
    let con = duckdb::Connection::open_with_flags(&args.input, config)?;
    let mut metadata = load_database_metadata(&con)?;
    metadata.database = args.input.display().to_string();
    let inventory = load_table_inventory(&con)?;

    if args.format_diagnostics == OutputFormat::Json {
        return print_json(&InspectJsonOutput {
            metadata,
            inventory,
        });
    }

    println!("Metadata");
    print_table(
        ["field", "value"],
        &[
            ["database", &metadata.database],
            ["converter version", &metadata.converter_version],
            ["source file", &metadata.source_file],
            ["model name", &metadata.model_name],
        ],
    );
    println!();
    println!("Inventory");
    let inventory_rows = inventory
        .iter()
        .map(|row| {
            [
                row.schema.as_str(),
                row.table.as_str(),
                row.kind.as_str(),
                row.row_count.as_str(),
            ]
        })
        .collect::<Vec<_>>();
    print_table(["schema", "table", "kind", "row_count"], &inventory_rows);
    Ok(())
}

fn total_time_line(start_time: Option<Instant>, now: Instant) -> Option<String> {
    start_time.map(|start| {
        let total = now.duration_since(start);
        format!("Total time: {:.2}s", total.as_secs_f64())
    })
}

fn print_total_time(start_time: Option<Instant>) {
    if let Some(line) = total_time_line(start_time, Instant::now()) {
        eprintln!("{}", line.green());
    }
}

fn convert(args: ConvertArgs) -> Result<()> {
    let json_mode = args.format_diagnostics == OutputFormat::Json;
    let input_path = resolve_input_path(&args.input)?;
    let input_dir = input_path
        .parent()
        .ok_or_else(|| eyre!("Input path has no parent directory"))?;
    let output_path = resolve_output_path(&input_path, args.output, args.force)?;
    let table_name_pattern =
        if let Some(pattern) = args.table_name_pattern.as_deref() {
            Some(regex::Regex::new(pattern).map_err(|err| {
                eyre!("Invalid --table-name-pattern regex {:?}: {}", pattern, err)
            })?)
        } else {
            None
        };

    let mut mp = None;
    let mut pb = None;
    let mut data_tables_pb = None;
    let mut data_merge_pb = None;
    let mut data_rows_pb = None;
    let mut data_parts_pb = None;
    let mut active_data_workers = 0usize;
    let mut worker_tables_pb: std::collections::BTreeMap<usize, ProgressBar> =
        std::collections::BTreeMap::new();
    let mut current_table = None;
    let mut last_data_table_was_final = false;
    let mut last_msg = String::new();
    let mut start_time = None;
    let mut last_mark = None;
    let mut term = None;
    if !args.no_progress_bar && !json_mode {
        let term_handle = Term::stderr();
        let _ = term_handle.hide_cursor();
        let multi = MultiProgress::new();
        multi.set_draw_target(ProgressDrawTarget::term(term_handle.clone(), 120));
        let spinner = multi.add(ProgressBar::new_spinner());
        spinner.set_style(
            ProgressStyle::with_template("{spinner:.green} {elapsed_precise:.dim} {msg}").unwrap(),
        );
        spinner.enable_steady_tick(Duration::from_millis(120));
        start_time = Some(Instant::now());
        last_mark = start_time;
        pb = Some(spinner);
        mp = Some(multi);
        term = Some(term_handle);
    }
    if let Some(term) = term.clone() {
        let _ = ctrlc::set_handler(move || {
            let _ = term.show_cursor();
            eprintln!();
            std::process::exit(130);
        });
    }
    struct CursorGuard(Option<Term>);
    impl Drop for CursorGuard {
        fn drop(&mut self) {
            if let Some(term) = self.0.as_ref() {
                let _ = term.show_cursor();
            }
        }
    }
    let _cursor_guard = CursorGuard(term.clone());
    let mut report = |msg: &str| {
        if json_mode {
            let _ = print_convert_json_event(ConvertJsonEvent::Status {
                message: msg.to_string(),
            });
            return;
        }
        if let Some(spinner) = pb.as_ref() {
            if msg != last_msg {
                let now = Instant::now();
                if !last_msg.is_empty() {
                    let delta = last_mark.map(|s| now.duration_since(s)).unwrap_or_default();
                    let line = format!("[+{:>6.2}s]", delta.as_secs_f64())
                        .dimmed()
                        .to_string();
                    let msg = last_msg.cyan().to_string();
                    spinner.println(format!("{line} {msg}"));
                }
                spinner.set_message(msg.to_string());
                last_msg.clear();
                last_msg.push_str(msg);
                last_mark = Some(now);
            }
        }
    };

    let mut report_data = |event: plexos2duckdb::ProgressEvent| {
        if json_mode {
            let json_event = match event {
                plexos2duckdb::ProgressEvent::DataTableStart {
                    index,
                    total,
                    table_name,
                    keys,
                } => ConvertJsonEvent::DataTableStart {
                    index,
                    total,
                    table_name,
                    keys,
                },
                plexos2duckdb::ProgressEvent::DataTableEnd => ConvertJsonEvent::DataTableEnd,
                plexos2duckdb::ProgressEvent::DataWriteStart {
                    rows,
                    partitions,
                    workers,
                } => ConvertJsonEvent::DataWriteStart {
                    rows,
                    partitions,
                    workers,
                },
                plexos2duckdb::ProgressEvent::DataWorkerTableStart {
                    worker_id,
                    index,
                    table_name,
                    keys,
                    rows,
                } => ConvertJsonEvent::DataWorkerTableStart {
                    worker_id,
                    index,
                    table_name,
                    keys,
                    rows,
                },
                plexos2duckdb::ProgressEvent::DataWorkerTableProgress {
                    worker_id,
                    index,
                    rows,
                } => ConvertJsonEvent::DataWorkerTableProgress {
                    worker_id,
                    index,
                    rows,
                },
                plexos2duckdb::ProgressEvent::DataWorkerTableEnd {
                    worker_id,
                    index,
                    rows,
                } => ConvertJsonEvent::DataWorkerTableEnd {
                    worker_id,
                    index,
                    rows,
                },
                plexos2duckdb::ProgressEvent::DataWorkerFinished {
                    worker_id,
                    completed,
                } => ConvertJsonEvent::DataWorkerFinished {
                    worker_id,
                    completed,
                },
                plexos2duckdb::ProgressEvent::DataMergeTableStart {
                    index,
                    total,
                    table_name,
                } => ConvertJsonEvent::DataMergeTableStart {
                    index,
                    total,
                    table_name,
                },
                plexos2duckdb::ProgressEvent::DataMergeTableEnd { index, total } => {
                    ConvertJsonEvent::DataMergeTableEnd { index, total }
                },
            };
            let _ = print_convert_json_event(json_event);
            return;
        }
        if args.no_progress_bar {
            return;
        }
        match event {
            plexos2duckdb::ProgressEvent::DataTableStart {
                index,
                total,
                table_name,
                keys,
            } => {
                if keys == 0 {
                    return;
                }
                last_data_table_was_final = index == total;
                current_table = Some(table_name);
                if data_tables_pb.is_none() {
                    if let Some(multi) = mp.as_ref() {
                        let bar = multi.add(ProgressBar::new(total as u64));
                        bar.set_style(
                            ProgressStyle::with_template(
                                "{prefix:>9.bold} {bar:10.cyan/blue} {pos:>2}/{len:2} {elapsed_precise:.dim} {msg:.cyan}",
                            )
                            .unwrap(),
                        );
                        bar.set_prefix("tables");
                        data_tables_pb = Some(bar);
                    }
                }
                if let Some(bar) = data_tables_pb.as_ref() {
                    bar.set_length(total as u64);
                    bar.set_position(index as u64);
                    let table = current_table.as_deref().unwrap_or("data");
                    bar.set_message(format!("{table} ({keys} keys)"));
                }
            },
            plexos2duckdb::ProgressEvent::DataTableEnd => {
                current_table = None;
                if last_data_table_was_final {
                    if let Some(bar) = data_tables_pb.as_ref() {
                        bar.set_message("done");
                    }
                }
            },
            plexos2duckdb::ProgressEvent::DataWriteStart {
                rows,
                partitions,
                workers,
            } => {
                active_data_workers = workers;
                if let Some(multi) = mp.as_ref() {
                    let rows_bar = multi.add(ProgressBar::new(rows));
                    rows_bar.set_style(
                        ProgressStyle::with_template(
                            "{prefix:>9.bold} {bar:20.cyan/blue} {percent:>3}% {human_pos}/{human_len} rows {elapsed_precise:.dim}",
                        )
                        .unwrap(),
                    );
                    rows_bar.set_prefix("write");
                    rows_bar.enable_steady_tick(Duration::from_millis(200));
                    data_rows_pb = Some(rows_bar);

                    let parts_bar = multi.add(ProgressBar::new(partitions as u64));
                    parts_bar.set_style(
                        ProgressStyle::with_template(
                            "{prefix:>9.bold} {pos}/{len} complete  {msg:.dim}",
                        )
                        .unwrap(),
                    );
                    parts_bar.set_prefix("parts");
                    parts_bar.set_message(format!("{active_data_workers} workers active"));
                    data_parts_pb = Some(parts_bar);
                }
            },
            plexos2duckdb::ProgressEvent::DataWorkerTableStart {
                worker_id,
                index,
                table_name,
                keys,
                rows,
            } => {
                if !worker_tables_pb.contains_key(&worker_id) {
                    if let Some(multi) = mp.as_ref() {
                        let bar = multi.add(ProgressBar::new(rows));
                        bar.set_style(
                            ProgressStyle::with_template(
                                "{prefix:>9.bold} {bar:20.green/blue} {percent:>3}% {human_pos}/{human_len} rows {elapsed_precise:.dim}\n           {wide_msg:.green}",
                            )
                            .unwrap(),
                        );
                        bar.set_prefix(format!("thread-{}", worker_id + 1));
                        bar.enable_steady_tick(Duration::from_millis(200));
                        worker_tables_pb.insert(worker_id, bar);
                    }
                }
                if let Some(bar) = worker_tables_pb.get(&worker_id) {
                    bar.reset();
                    bar.set_length(rows);
                    bar.set_message(format!(
                        "{table_name} ({keys} keys; {} tasks completed)",
                        index.saturating_sub(1)
                    ));
                }
            },
            plexos2duckdb::ProgressEvent::DataWorkerTableProgress {
                worker_id, rows, ..
            } => {
                if let Some(bar) = worker_tables_pb.get(&worker_id) {
                    bar.set_position(rows);
                }
            },
            plexos2duckdb::ProgressEvent::DataWorkerTableEnd {
                worker_id,
                index,
                rows,
            } => {
                if let Some(bar) = worker_tables_pb.get(&worker_id) {
                    bar.set_position(rows);
                    bar.set_message(format!("{index} tasks completed; waiting for work"));
                }
                if let Some(bar) = data_rows_pb.as_ref() {
                    bar.inc(rows);
                }
                if let Some(bar) = data_parts_pb.as_ref() {
                    bar.inc(1);
                }
            },
            plexos2duckdb::ProgressEvent::DataWorkerFinished {
                worker_id,
                completed,
            } => {
                if let Some(bar) = worker_tables_pb.get(&worker_id) {
                    bar.finish_with_message(format!("{completed} tasks completed"));
                }
                active_data_workers -= 1;
                if let Some(bar) = data_parts_pb.as_ref() {
                    bar.set_message(format!("{active_data_workers} workers active"));
                    if active_data_workers == 0 && bar.position() == bar.length().unwrap_or(0) {
                        bar.finish();
                        if let Some(rows_bar) = data_rows_pb.as_ref() {
                            rows_bar.finish();
                        }
                    }
                }
            },
            plexos2duckdb::ProgressEvent::DataMergeTableStart {
                index,
                total,
                table_name,
            } => {
                if data_merge_pb.is_none() {
                    if let Some(multi) = mp.as_ref() {
                        let bar = multi.add(ProgressBar::new(total as u64));
                        bar.set_style(
                            ProgressStyle::with_template(
                                "{prefix:>9.bold} {bar:10.yellow/blue} {pos:>3}/{len:3} {elapsed_precise:.dim} {msg:.yellow}",
                            )
                            .unwrap(),
                        );
                        bar.set_prefix("merge");
                        data_merge_pb = Some(bar);
                    }
                }
                if let Some(bar) = data_merge_pb.as_ref() {
                    bar.set_length(total as u64);
                    bar.set_position(index.saturating_sub(1) as u64);
                    bar.set_message(table_name);
                }
            },
            plexos2duckdb::ProgressEvent::DataMergeTableEnd { index, total } => {
                if let Some(bar) = data_merge_pb.as_ref() {
                    bar.set_length(total as u64);
                    bar.set_position(index as u64);
                    if index == total {
                        bar.set_message("done");
                    }
                }
            },
        }
    };

    let dataset = read_solution(&input_path, &mut report)?;

    // Sidecar metadata belongs in the database, not in the parse-only summary.
    let model_name = dataset.model_name();
    let log_path = input_dir.join(format!("Model ( {model_name} ) Log.txt"));
    let dataset = if !model_name.contains(['/', '\\']) && log_path.exists() {
        ensure_output_is_not_input(&output_path, &log_path)?;
        report("Reading simulation log");
        dataset.with_simulation_log(std::fs::read_to_string(&log_path)?)
    } else {
        dataset
    };
    let run_stats_path = input_dir.join("runstats.json");
    let dataset = if let Ok(run_stats) = std::fs::read_to_string(&run_stats_path) {
        ensure_output_is_not_input(&output_path, &run_stats_path)?;
        report("Reading run stats");
        dataset.with_run_stats(run_stats)
    } else {
        dataset
    };

    report("Creating DuckDB database");
    let mut builder = dataset.to_duckdb(&output_path).with_overwrite(args.force);
    if let Some(threads) = args.n_threads {
        builder = builder.with_data_write_threads(threads.get());
    }
    if let Some(pattern) = table_name_pattern {
        builder = builder.with_data_table_name_pattern(pattern);
    }
    if let Some(path) = args.external_data_parquet_dir.as_ref() {
        builder = builder.with_external_data_parquet_dir(path);
    }
    let builder = if json_mode || !args.no_progress_bar {
        builder
            .with_progress(&mut report)
            .with_events(&mut report_data)
    } else {
        builder
    };
    builder.run()?;
    if json_mode {
        print_convert_json_event(ConvertJsonEvent::Completed {
            output: output_path.display().to_string(),
        })?;
        return Ok(());
    }
    if let Some(spinner) = pb.as_ref() {
        if !last_msg.is_empty() {
            let now = Instant::now();
            let delta = last_mark.map(|s| now.duration_since(s)).unwrap_or_default();
            let line = format!("[+{:>6.2}s]", delta.as_secs_f64())
                .dimmed()
                .to_string();
            let msg = last_msg.cyan().to_string();
            spinner.println(format!("{line} {msg}"));
        }
        spinner.finish_and_clear();
    }
    if let Some(term) = term.as_ref() {
        let _ = term.show_cursor();
    }
    if let Some(bar) = data_tables_pb.as_ref() {
        bar.finish_and_clear();
    }
    if let Some(bar) = data_merge_pb.as_ref() {
        bar.finish_and_clear();
    }
    for bar in worker_tables_pb.values() {
        bar.finish_and_clear();
    }
    if let Some(bar) = data_rows_pb.as_ref() {
        bar.finish_and_clear();
    }
    if let Some(bar) = data_parts_pb.as_ref() {
        bar.finish_and_clear();
    }
    print_total_time(start_time);
    println!(
        "{} {}",
        "DuckDB database created at:".green(),
        output_path.display().to_string().blue()
    );
    Ok(())
}

fn print_completions<G: Generator>(generator: G) {
    let mut cmd = Cli::command();
    generate(generator, &mut cmd, "plexos2duckdb", &mut std::io::stdout());
}

fn generate_completions(args: CompletionsArgs) {
    match args.shell {
        Shell::Bash => print_completions(Shell::Bash),
        Shell::Elvish => print_completions(Shell::Elvish),
        Shell::Fish => print_completions(Shell::Fish),
        Shell::PowerShell => print_completions(Shell::PowerShell),
        Shell::Zsh => print_completions(Shell::Zsh),
        _ => unreachable!("unsupported clap_complete shell variant"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn total_time_line_uses_supplied_finish_time() {
        let start = Instant::now();
        let finish = start + Duration::from_millis(49_570);

        assert_eq!(
            total_time_line(Some(start), finish).as_deref(),
            Some("Total time: 49.57s")
        );
    }

    #[test]
    fn total_time_line_is_absent_without_start_time() {
        assert_eq!(total_time_line(None, Instant::now()), None);
    }
}

pub fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Convert(args) => convert(args),
        Command::PrintSummary(args) => print_solution_summary(args),
        Command::Inspect(args) => inspect_database(args),
        Command::Completions(args) => {
            generate_completions(args);
            Ok(())
        },
    }
}
