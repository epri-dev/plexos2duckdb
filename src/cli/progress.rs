use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use color_eyre::Result;
use console::Term;
use indicatif::{MultiProgress, ProgressBar, ProgressDrawTarget, ProgressStyle};
use owo_colors::OwoColorize;
use plexos2duckdb::ProgressEvent;
use serde::Serialize;

use super::print_json;

pub(super) struct ConvertProgress {
    json_mode: bool,
    cursor: Option<CursorGuard>,
    data: DataBars,
    status: Option<StatusBar>,
    multi: Option<MultiProgress>,
}

impl ConvertProgress {
    pub(super) fn new(json_mode: bool, no_progress_bar: bool) -> Self {
        let mut progress = Self {
            json_mode,
            cursor: None,
            data: DataBars::default(),
            status: None,
            multi: None,
        };
        if !no_progress_bar && !json_mode {
            let term = Term::stderr();
            let _ = term.hide_cursor();
            let multi = MultiProgress::new();
            multi.set_draw_target(ProgressDrawTarget::term(term.clone(), 120));
            progress.status = Some(StatusBar::new(&multi));
            progress.multi = Some(multi);
            progress.cursor = Some(CursorGuard::new(term));
        }
        progress
    }

    pub(super) fn callbacks(&mut self) -> (impl FnMut(&str), impl FnMut(ProgressEvent)) {
        let json_mode = self.json_mode;
        let status = &mut self.status;
        let data = &mut self.data;
        let multi = &self.multi;
        let report = move |msg: &str| {
            if json_mode {
                let _ = print_convert_json_event(ConvertJsonEvent::Status {
                    message: msg.to_string(),
                });
            } else if let Some(status) = status.as_mut() {
                status.report(msg);
            }
        };
        let report_data = move |event: ProgressEvent| {
            if json_mode {
                let _ = print_convert_json_event(event.into());
            } else if let Some(multi) = multi {
                data.report(multi, event);
            }
        };
        (report, report_data)
    }

    pub(super) fn finish(&self, output_path: &Path) -> Result<()> {
        if self.json_mode {
            return print_convert_json_event(ConvertJsonEvent::Completed {
                output: output_path.display().to_string(),
            });
        }
        if let Some(status) = &self.status {
            status.finish();
        }
        if let Some(cursor) = &self.cursor {
            cursor.show();
        }
        self.data.finish();
        print_total_time(self.status.as_ref().map(|status| status.start_time));
        println!(
            "{} {}",
            "DuckDB database created at:".green(),
            output_path.display().to_string().blue()
        );
        Ok(())
    }
}

struct CursorGuard(Term);

impl CursorGuard {
    fn new(term: Term) -> Self {
        let handler_term = term.clone();
        let _ = ctrlc::set_handler(move || {
            let _ = handler_term.show_cursor();
            eprintln!();
            std::process::exit(130);
        });
        Self(term)
    }

    fn show(&self) {
        let _ = self.0.show_cursor();
    }
}

impl Drop for CursorGuard {
    fn drop(&mut self) {
        self.show();
    }
}

struct StatusBar {
    spinner: ProgressBar,
    start_time: Instant,
    last_mark: Instant,
    last_msg: String,
}

impl StatusBar {
    fn new(multi: &MultiProgress) -> Self {
        let spinner = multi.add(ProgressBar::new_spinner());
        spinner.set_style(
            ProgressStyle::with_template("{spinner:.green} {elapsed_precise:.dim} {msg}").unwrap(),
        );
        spinner.enable_steady_tick(Duration::from_millis(120));
        let start_time = Instant::now();
        Self {
            spinner,
            start_time,
            last_mark: start_time,
            last_msg: String::new(),
        }
    }

    fn report(&mut self, msg: &str) {
        if msg != self.last_msg {
            let now = Instant::now();
            self.print_last_message(now);
            self.spinner.set_message(msg.to_string());
            self.last_msg.clear();
            self.last_msg.push_str(msg);
            self.last_mark = now;
        }
    }

    fn print_last_message(&self, now: Instant) {
        if !self.last_msg.is_empty() {
            let delta = now.duration_since(self.last_mark);
            let line = format!("[+{:>6.2}s]", delta.as_secs_f64())
                .dimmed()
                .to_string();
            let msg = self.last_msg.cyan().to_string();
            self.spinner.println(format!("{line} {msg}"));
        }
    }

    fn finish(&self) {
        self.print_last_message(Instant::now());
        self.spinner.finish_and_clear();
    }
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

#[derive(Default)]
struct DataBars {
    active_data_workers: usize,
    last_data_table_was_final: bool,
    worker_tables: BTreeMap<usize, ProgressBar>,
    parts: Option<ProgressBar>,
    rows: Option<ProgressBar>,
    merge: Option<ProgressBar>,
    tables: Option<ProgressBar>,
}

impl DataBars {
    fn report(&mut self, multi: &MultiProgress, event: ProgressEvent) {
        match event {
            ProgressEvent::DataTableStart {
                index,
                total,
                table_name,
                keys,
            } => {
                if keys == 0 {
                    return;
                }
                self.last_data_table_was_final = index == total;
                let bar = self.tables.get_or_insert_with(|| {
                    let bar = multi.add(ProgressBar::new(total as u64));
                    bar.set_style(
                        ProgressStyle::with_template(
                            "{prefix:>9.bold} {bar:10.cyan/blue} {pos:>2}/{len:2} {elapsed_precise:.dim} {msg:.cyan}",
                        )
                        .unwrap(),
                    );
                    bar.set_prefix("tables");
                    bar
                });
                bar.set_length(total as u64);
                bar.set_position(index as u64);
                bar.set_message(format!("{table_name} ({keys} keys)"));
            },
            ProgressEvent::DataTableEnd => {
                if self.last_data_table_was_final
                    && let Some(bar) = &self.tables
                {
                    bar.set_message("done");
                }
            },
            ProgressEvent::DataWriteStart {
                rows,
                partitions,
                workers,
            } => {
                self.active_data_workers = workers;
                let rows_bar = multi.add(ProgressBar::new(rows));
                rows_bar.set_style(
                    ProgressStyle::with_template(
                        "{prefix:>9.bold} {bar:20.cyan/blue} {percent:>3}% {human_pos}/{human_len} rows {elapsed_precise:.dim}",
                    )
                    .unwrap(),
                );
                rows_bar.set_prefix("write");
                rows_bar.enable_steady_tick(Duration::from_millis(200));
                self.rows = Some(rows_bar);

                let parts_bar = multi.add(ProgressBar::new(partitions as u64));
                parts_bar.set_style(
                    ProgressStyle::with_template(
                        "{prefix:>9.bold} {pos}/{len} complete  {msg:.dim}",
                    )
                    .unwrap(),
                );
                parts_bar.set_prefix("parts");
                parts_bar.set_message(format!("{workers} workers active"));
                self.parts = Some(parts_bar);
            },
            ProgressEvent::DataWorkerTableStart {
                worker_id,
                index,
                table_name,
                keys,
                rows,
            } => {
                let bar = self.worker_tables.entry(worker_id).or_insert_with(|| {
                    let bar = multi.add(ProgressBar::new(rows));
                    bar.set_style(
                        ProgressStyle::with_template(
                            "{prefix:>9.bold} {bar:20.green/blue} {percent:>3}% {human_pos}/{human_len} rows {elapsed_precise:.dim}\n           {wide_msg:.green}",
                        )
                        .unwrap(),
                    );
                    bar.set_prefix(format!("thread-{}", worker_id + 1));
                    bar.enable_steady_tick(Duration::from_millis(200));
                    bar
                });
                bar.reset();
                bar.set_length(rows);
                bar.set_message(format!(
                    "{table_name} ({keys} keys; {} tasks completed)",
                    index.saturating_sub(1)
                ));
            },
            ProgressEvent::DataWorkerTableProgress {
                worker_id, rows, ..
            } => {
                if let Some(bar) = self.worker_tables.get(&worker_id) {
                    bar.set_position(rows);
                }
            },
            ProgressEvent::DataWorkerTableEnd {
                worker_id,
                index,
                rows,
            } => {
                if let Some(bar) = self.worker_tables.get(&worker_id) {
                    bar.set_position(rows);
                    bar.set_message(format!("{index} tasks completed; waiting for work"));
                }
                if let Some(bar) = &self.rows {
                    bar.inc(rows);
                }
                if let Some(bar) = &self.parts {
                    bar.inc(1);
                }
            },
            ProgressEvent::DataWorkerFinished {
                worker_id,
                completed,
            } => {
                if let Some(bar) = self.worker_tables.get(&worker_id) {
                    bar.finish_with_message(format!("{completed} tasks completed"));
                }
                self.active_data_workers -= 1;
                if let Some(bar) = &self.parts {
                    bar.set_message(format!("{} workers active", self.active_data_workers));
                    if self.active_data_workers == 0 && bar.position() == bar.length().unwrap_or(0)
                    {
                        bar.finish();
                        if let Some(rows_bar) = &self.rows {
                            rows_bar.finish();
                        }
                    }
                }
            },
            ProgressEvent::DataMergeTableStart {
                index,
                total,
                table_name,
            } => {
                let bar = self.merge.get_or_insert_with(|| {
                    let bar = multi.add(ProgressBar::new(total as u64));
                    bar.set_style(
                        ProgressStyle::with_template(
                            "{prefix:>9.bold} {bar:10.yellow/blue} {pos:>3}/{len:3} {elapsed_precise:.dim} {msg:.yellow}",
                        )
                        .unwrap(),
                    );
                    bar.set_prefix("merge");
                    bar
                });
                bar.set_length(total as u64);
                bar.set_position(index.saturating_sub(1) as u64);
                bar.set_message(table_name);
            },
            ProgressEvent::DataMergeTableEnd { index, total } => {
                if let Some(bar) = &self.merge {
                    bar.set_length(total as u64);
                    bar.set_position(index as u64);
                    if index == total {
                        bar.set_message("done");
                    }
                }
            },
        }
    }

    fn finish(&self) {
        if let Some(bar) = &self.tables {
            bar.finish_and_clear();
        }
        if let Some(bar) = &self.merge {
            bar.finish_and_clear();
        }
        for bar in self.worker_tables.values() {
            bar.finish_and_clear();
        }
        if let Some(bar) = &self.rows {
            bar.finish_and_clear();
        }
        if let Some(bar) = &self.parts {
            bar.finish_and_clear();
        }
    }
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

impl From<ProgressEvent> for ConvertJsonEvent {
    fn from(event: ProgressEvent) -> Self {
        match event {
            ProgressEvent::DataTableStart {
                index,
                total,
                table_name,
                keys,
            } => Self::DataTableStart {
                index,
                total,
                table_name,
                keys,
            },
            ProgressEvent::DataTableEnd => Self::DataTableEnd,
            ProgressEvent::DataWriteStart {
                rows,
                partitions,
                workers,
            } => Self::DataWriteStart {
                rows,
                partitions,
                workers,
            },
            ProgressEvent::DataWorkerTableStart {
                worker_id,
                index,
                table_name,
                keys,
                rows,
            } => Self::DataWorkerTableStart {
                worker_id,
                index,
                table_name,
                keys,
                rows,
            },
            ProgressEvent::DataWorkerTableProgress {
                worker_id,
                index,
                rows,
            } => Self::DataWorkerTableProgress {
                worker_id,
                index,
                rows,
            },
            ProgressEvent::DataWorkerTableEnd {
                worker_id,
                index,
                rows,
            } => Self::DataWorkerTableEnd {
                worker_id,
                index,
                rows,
            },
            ProgressEvent::DataWorkerFinished {
                worker_id,
                completed,
            } => Self::DataWorkerFinished {
                worker_id,
                completed,
            },
            ProgressEvent::DataMergeTableStart {
                index,
                total,
                table_name,
            } => Self::DataMergeTableStart {
                index,
                total,
                table_name,
            },
            ProgressEvent::DataMergeTableEnd { index, total } => {
                Self::DataMergeTableEnd { index, total }
            },
        }
    }
}

fn print_convert_json_event(event: ConvertJsonEvent) -> Result<()> {
    print_json(&ConvertJsonEnvelope {
        timestamp: chrono::Utc::now().to_rfc3339(),
        event,
    })
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::total_time_line;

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
