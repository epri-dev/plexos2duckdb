use color_eyre::Result;

use crate::solution::SolutionDataset;

mod data;
mod duckdb_writer;
mod parquet_writer;
mod plan;
mod publication;
mod raw;
mod views;

pub use publication::validate_duckdb_output_path;

#[cfg(test)]
pub(crate) use raw::{
    populate_table_attribute_data, populate_table_key_indexes, populate_table_samples,
};

impl SolutionDataset {
    pub fn to_duckdb<P: AsRef<std::path::Path>>(&self, db_path: P) -> DuckdbBuilder<'_> {
        DuckdbBuilder::new(self, db_path)
    }

    fn report_duckdb_progress(progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>, msg: &str) {
        if let Some(report) = progress.as_mut() {
            report(DuckdbProgress::Report(msg.to_string()));
        }
    }
}

pub struct DuckdbBuilder<'a> {
    dataset: &'a SolutionDataset,
    db_path: std::path::PathBuf,
    data_write_threads: Option<usize>,
    data_table_name_pattern: Option<regex::Regex>,
    external_data_parquet_dir: Option<std::path::PathBuf>,
    overwrite: bool,
    report: Option<&'a mut dyn FnMut(&str)>,
    progress: Option<&'a mut dyn FnMut(ProgressEvent)>,
}

impl<'a> DuckdbBuilder<'a> {
    fn new<P: AsRef<std::path::Path>>(dataset: &'a SolutionDataset, db_path: P) -> Self {
        Self {
            dataset,
            db_path: db_path.as_ref().to_path_buf(),
            data_write_threads: None,
            data_table_name_pattern: None,
            external_data_parquet_dir: None,
            overwrite: false,
            report: None,
            progress: None,
        }
    }

    pub fn with_overwrite(mut self, overwrite: bool) -> Self {
        self.overwrite = overwrite;
        self
    }

    pub fn with_data_write_threads(mut self, threads: usize) -> Self {
        self.data_write_threads = Some(threads.max(1));
        self
    }

    pub fn with_data_table_name_pattern(mut self, pattern: regex::Regex) -> Self {
        self.data_table_name_pattern = Some(pattern);
        self
    }

    /// Write Hive-partitioned Parquet under a separate run directory and expose it
    /// through the DuckDB data views. Relative paths resolve beside the database.
    pub fn with_external_data_parquet_dir<P: AsRef<std::path::Path>>(mut self, path: P) -> Self {
        self.external_data_parquet_dir = Some(path.as_ref().to_path_buf());
        self
    }

    pub fn with_progress(mut self, report: &'a mut dyn FnMut(&str)) -> Self {
        self.report = Some(report);
        self
    }

    pub fn with_events(mut self, progress: &'a mut dyn FnMut(ProgressEvent)) -> Self {
        self.progress = Some(progress);
        self
    }

    pub fn run(self) -> Result<()> {
        let Self {
            dataset,
            db_path,
            data_write_threads,
            data_table_name_pattern,
            external_data_parquet_dir,
            overwrite,
            mut report,
            mut progress,
        } = self;
        let db_path = db_path.as_path();
        dataset.ensure_output_is_not_source(db_path)?;
        validate_duckdb_output_path(db_path)?;
        // Fail before expensive work and recheck at publication under the destination lock.
        publication::check_destination_wal(db_path)?;

        // The same selection must drive data storage, the catalog and report views.
        let selected = dataset
            .data_tables
            .iter()
            .filter(|group| {
                data_table_name_pattern
                    .as_ref()
                    .is_none_or(|re| re.is_match(&group.name))
            })
            .collect::<Vec<_>>();

        let has_callbacks = report.is_some() || progress.is_some();
        let mut combined = |update: DuckdbProgress| match update {
            DuckdbProgress::Report(msg) => {
                if let Some(report) = report.as_mut() {
                    report(msg.as_str());
                }
            },
            DuckdbProgress::Event(event) => {
                if let Some(progress) = progress.as_mut() {
                    progress(event);
                }
            },
        };
        let mut steps = Steps {
            index: 0,
            progress: if has_callbacks {
                Some(&mut combined)
            } else {
                None
            },
        };

        let (connection, staging_dir) = steps.run("Initializing DuckDB", |_| {
            publication::open_duckdb_write_connection(db_path)
        })?;
        // Close the database before dropping its staging directory on error.
        let mut con = connection;
        steps.run("Configuring DuckDB session", |_| {
            con.execute_batch("SET preserve_insertion_order = false;")?;
            Ok(())
        })?;
        steps.run("Creating raw schema", |_| {
            con.execute_batch("CREATE SCHEMA IF NOT EXISTS raw;")?;
            Ok(())
        })?;

        for &(label, populate) in METADATA_STEPS {
            steps.run(label, |_| populate(dataset, &mut con))?;
        }

        let external_dir = steps.run("Writing time series data", |progress| {
            dataset.populate_table_data(
                &mut con,
                progress,
                data_write_threads,
                &selected,
                db_path,
                external_data_parquet_dir.as_deref(),
            )
        })?;

        steps.run("Creating processed views", |_| {
            views::create_processed_views(dataset, &mut con)
        })?;
        steps.run("Creating result catalog and report views", |_| {
            views::populate_result_tables(dataset, &mut con, &selected)?;
            views::create_report_views(dataset, &mut con, &selected)
        })?;
        // Catch drift in the public progress count before publishing anything.
        assert_eq!(
            steps.index + 1,
            Steps::TOTAL,
            "duckdb progress plan and execution are out of sync"
        );
        steps.run("Persisting DuckDB database", |_| {
            publication::persist_duckdb_database(con, staging_dir, db_path, overwrite)?;
            // The published views now depend on these files. Until this point
            // they are private to this conversion and are cleaned up on error.
            if let Some(dir) = external_dir {
                let _ = dir.keep();
            }
            Ok(())
        })
    }
}

// Keep each label next to its operation; progress consumers depend on this order.
type Populate = fn(&SolutionDataset, &mut duckdb::Connection) -> Result<()>;
const METADATA_STEPS: &[(&str, Populate)] = &[
    ("Writing metadata", raw::populate_table_metadata),
    ("Writing config", raw::populate_table_config),
    (
        "Writing PLEXOS parameters",
        raw::populate_table_plexos_parameters,
    ),
    ("Writing memberships", raw::populate_table_memberships),
    ("Writing collections", raw::populate_table_collections),
    ("Writing classes", raw::populate_table_classes),
    ("Writing class groups", raw::populate_table_class_groups),
    ("Writing categories", raw::populate_table_categories),
    ("Writing bands", raw::populate_table_bands),
    ("Writing models", raw::populate_table_models),
    ("Writing objects", raw::populate_table_objects),
    ("Writing keys", raw::populate_table_keys),
    ("Writing key indexes", raw::populate_table_key_indexes),
    ("Writing properties", raw::populate_table_properties),
    ("Writing timeslices", raw::populate_table_timeslices),
    ("Writing samples", raw::populate_table_samples),
    ("Writing units", raw::populate_table_units),
    ("Writing memo objects", raw::populate_table_memo_objects),
    ("Writing custom columns", raw::populate_table_custom_columns),
    ("Writing attribute data", raw::populate_table_attribute_data),
    ("Writing attributes", raw::populate_table_attributes),
    (
        "Writing timestamp blocks",
        raw::populate_table_timestamps_block,
    ),
];

#[derive(Debug, Clone)]
pub enum ProgressEvent {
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
}

#[derive(Debug)]
enum DuckdbProgress {
    Report(String),
    Event(ProgressEvent),
}

struct Steps<'a> {
    index: usize,
    progress: Option<&'a mut dyn FnMut(DuckdbProgress)>,
}

impl Steps<'_> {
    // Three setup operations precede metadata; data, views, reports and publication follow.
    const TOTAL: usize = 3 + METADATA_STEPS.len() + 4;

    fn run<T>(
        &mut self,
        label: &str,
        action: impl FnOnce(&mut Option<&mut dyn FnMut(DuckdbProgress)>) -> Result<T>,
    ) -> Result<T> {
        self.index += 1;
        if let Some(report) = self.progress.as_mut() {
            report(DuckdbProgress::Report(label.to_owned()));
            // Zero keys identifies a conversion step, not a completed result table.
            report(DuckdbProgress::Event(ProgressEvent::DataTableStart {
                index: self.index,
                total: Self::TOTAL,
                table_name: label.to_owned(),
                keys: 0,
            }));
        }
        let result = action(&mut self.progress);
        if let Some(report) = self.progress.as_mut() {
            report(DuckdbProgress::Event(ProgressEvent::DataTableEnd));
        }
        result
    }
}

fn quote_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('\"', "\"\""))
}

fn sql_string_literal(value: &str) -> String {
    value.replace('\'', "''")
}

#[cfg(test)]
#[path = "../../tests/unit/duckdb_writer.rs"]
mod duckdb_writer_tests;
