use std::path::Path;

use color_eyre::{Result, eyre::eyre};
use plexos2duckdb::SolutionDataset;

use super::progress::ConvertProgress;
use super::{
    ConvertArgs, OutputFormat, ensure_output_is_not_input, read_solution, resolve_input_path,
    resolve_output_path,
};

pub(super) fn convert(args: ConvertArgs) -> Result<()> {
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

    let mut progress = ConvertProgress::new(json_mode, args.no_progress_bar);
    // Keep dataset teardown out of the reported conversion time.
    let dataset;
    {
        let (mut report, mut report_data) = progress.callbacks();
        dataset = read_solution_with_sidecars(&input_path, input_dir, &output_path, &mut report)?;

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
    }
    progress.finish(&output_path)
}

fn read_solution_with_sidecars(
    input_path: &Path,
    input_dir: &Path,
    output_path: &Path,
    report: &mut dyn FnMut(&str),
) -> Result<SolutionDataset> {
    let dataset = read_solution(input_path, report)?;

    // Sidecar metadata belongs in the database, not in the parse-only summary.
    let model_name = dataset.model_name();
    let log_path = input_dir.join(format!("Model ( {model_name} ) Log.txt"));
    let dataset = if !model_name.contains(['/', '\\']) && log_path.exists() {
        ensure_output_is_not_input(output_path, &log_path)?;
        report("Reading simulation log");
        dataset.with_simulation_log(std::fs::read_to_string(&log_path)?)
    } else {
        dataset
    };
    let run_stats_path = input_dir.join("runstats.json");
    let dataset = if let Ok(run_stats) = std::fs::read_to_string(&run_stats_path) {
        ensure_output_is_not_input(output_path, &run_stats_path)?;
        report("Reading run stats");
        dataset.with_run_stats(run_stats)
    } else {
        dataset
    };
    Ok(dataset)
}
