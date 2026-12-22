use std::time::Duration;

use color_eyre::Result;
use indicatif::{ProgressBar, ProgressStyle};
use serde::Serialize;

use super::{OutputFormat, PrintSummaryArgs, print_json, read_solution, resolve_input_path};

#[derive(Debug, Serialize)]
struct SolutionSummaryJsonOutput<'a> {
    input: String,
    model_name: &'a str,
    counts: std::collections::BTreeMap<&'static str, usize>,
}

pub(super) fn print_solution_summary(args: PrintSummaryArgs) -> Result<()> {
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
