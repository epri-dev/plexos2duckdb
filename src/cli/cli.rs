use clap::{CommandFactory, Parser, Subcommand, ValueEnum};
use clap_complete::{Generator, Shell, generate};
use color_eyre::{Result, eyre::eyre};
use owo_colors::OwoColorize;
use serde::Serialize;

mod convert;
mod inspect;
mod progress;
mod summary;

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

pub fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Convert(args) => convert::convert(args),
        Command::PrintSummary(args) => summary::print_solution_summary(args),
        Command::Inspect(args) => inspect::inspect_database(args),
        Command::Completions(args) => {
            generate_completions(args);
            Ok(())
        },
    }
}

fn print_json<T: Serialize>(value: &T) -> Result<()> {
    println!("{}", serde_json::to_string(value)?);
    Ok(())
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
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("zip"))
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
