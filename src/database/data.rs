use color_eyre::{Result, eyre::eyre};

use super::{
    DuckdbProgress, ProgressEvent, duckdb_writer,
    parquet_writer::{ExternalParquetLayout, StagedDataFiles},
    plan::DataTableWritePlan,
    publication,
};
use crate::solution::{MaterializedPeriodDataFiles, ResultGroup, SolutionDataset};

enum DataWriter<'a> {
    Direct(duckdb_writer::Writer),
    Parquet {
        layout: &'a ExternalParquetLayout,
        files: &'a mut StagedDataFiles,
    },
}

pub(super) struct DataWriteQueue {
    plans: std::sync::Mutex<std::vec::IntoIter<(usize, DataTableWritePlan)>>,
    cancelled: std::sync::atomic::AtomicBool,
}

impl DataWriteQueue {
    pub(super) fn new(plans: Vec<DataTableWritePlan>) -> Self {
        let mut part_counts = std::collections::HashMap::<String, usize>::new();
        let mut numbered_plans = Vec::with_capacity(plans.len());
        for plan in plans {
            let part = part_counts.entry(plan.table_name.clone()).or_default();
            numbered_plans.push((*part, plan));
            *part += 1;
        }
        // Number each property's files in series order before scheduling larger jobs first.
        numbered_plans.sort_by_key(|(_, plan)| std::cmp::Reverse(plan.estimated_values));
        Self {
            plans: std::sync::Mutex::new(numbered_plans.into_iter()),
            cancelled: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub(super) fn next(&self) -> Result<Option<(usize, DataTableWritePlan)>> {
        let mut plans = self
            .plans
            .lock()
            .map_err(|_| eyre!("Data write queue lock poisoned"))?;
        if self.cancelled.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(None);
        }
        Ok(plans.next())
    }

    fn cancel(&self) {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

pub(super) struct RowProgress {
    worker_id: usize,
    index: usize,
    sender: std::sync::mpsc::Sender<DataWriteWorkerEvent>,
    rows: u64,
    last_report: std::time::Instant,
}

impl RowProgress {
    pub(super) fn advance(&mut self, count: usize) -> Result<()> {
        self.rows = self
            .rows
            .checked_add(count as u64)
            .ok_or_else(|| eyre!("Written data row count exceeds u64"))?;
        // Throttle by time rather than batch size: a DuckDB vector is much
        // smaller than a Parquet batch, but both feed the same progress UI.
        if self.last_report.elapsed() >= std::time::Duration::from_millis(200) {
            let event = ProgressEvent::DataWorkerTableProgress {
                worker_id: self.worker_id,
                index: self.index,
                rows: self.rows,
            };
            self.sender
                .send(DataWriteWorkerEvent::Progress(event))
                .map_err(|_| eyre!("Data write progress receiver stopped"))?;
            self.last_report = std::time::Instant::now();
        }
        Ok(())
    }
}

#[derive(Debug)]
enum DataWriteWorkerEvent {
    Progress(ProgressEvent),
    TableCompleted {
        worker_id: usize,
        index: usize,
        table_name: String,
        keys: usize,
        rows: u64,
    },
}

impl SolutionDataset {
    pub(super) fn populate_table_data(
        &self,
        con: &mut duckdb::Connection,
        progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
        data_write_threads: Option<usize>,
        data_tables: &[&ResultGroup],
        db_path: &std::path::Path,
        external_data_parquet_dir: Option<&std::path::Path>,
    ) -> Result<Option<tempfile::TempDir>> {
        con.execute_batch("CREATE SCHEMA IF NOT EXISTS data;")?;

        let plans = self.build_data_table_plans(data_tables)?;
        if plans.is_empty() {
            return Ok(None);
        }

        if external_data_parquet_dir.is_none() {
            for plan in &plans {
                self.create_data_table(con, plan)?;
            }
        }

        let staging_parent = publication::duckdb_staging_parent(db_path);
        let materialized_period_data =
            self.prepare_period_data_for_plans(&plans, staging_parent.as_path(), progress)?;

        let run_dir = if let Some(external_data_parquet_dir) = external_data_parquet_dir {
            let parent =
                Self::resolve_external_data_parquet_dir(db_path, external_data_parquet_dir)?;
            std::fs::create_dir_all(&parent)?;
            // Each staged database gets its own files, even when the parent directory is shared.
            let run_dir = tempfile::Builder::new()
                .prefix("plexos2duckdb-data-")
                .tempdir_in(parent)?;
            Some(run_dir)
        } else {
            None
        };
        let layout = run_dir
            .as_ref()
            .map(|dir| ExternalParquetLayout::new(dir.path(), data_tables))
            .transpose()?;
        self.write_data_tables(
            con,
            plans,
            data_write_threads,
            layout.as_ref(),
            materialized_period_data.as_ref(),
            progress,
        )?;
        Ok(run_dir)
    }

    pub(super) fn prepare_period_data_for_plans(
        &self,
        plans: &[DataTableWritePlan],
        staging_parent: &std::path::Path,
        progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<Option<MaterializedPeriodDataFiles>> {
        // A BIN can back many properties. Verify each selected period only once.
        let mut selected = std::collections::BTreeMap::new();
        for plan in plans {
            for &index_id in &plan.index_ids {
                let id = self.key_index(index_id)?.period_type_id;
                selected
                    .entry(id)
                    .or_insert_with(|| plan.table_name.as_str());
            }
        }
        self.prepare_period_data(selected, staging_parent, |msg| {
            Self::report_duckdb_progress(progress, msg)
        })
    }

    pub(super) fn write_data_tables(
        &self,
        con: &mut duckdb::Connection,
        mut plans: Vec<DataTableWritePlan>,
        configured_threads: Option<usize>,
        layout: Option<&ExternalParquetLayout>,
        materialized_period_data: Option<&MaterializedPeriodDataFiles>,
        progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        if layout.is_some() {
            for plan in &mut plans {
                self.order_parquet_series(&mut plan.index_ids)?;
            }
        }
        let total_tables = plans.len();
        let total_tasks = plans.iter().map(|plan| plan.index_ids.len().max(1)).sum();
        let worker_count = Self::resolve_data_write_threads(total_tasks, configured_threads);
        let plans = self.partition_data_table_plans(plans, worker_count)?;
        let worker_count = worker_count.min(plans.len());
        let total_rows = Self::planned_data_rows(&plans)?;
        let mut table_progress = std::collections::BTreeMap::<String, (usize, usize)>::new();
        for plan in &plans {
            let (remaining_parts, _) = table_progress.entry(plan.table_name.clone()).or_default();
            *remaining_parts += 1;
        }
        let target = if layout.is_some() {
            "external parquet tables"
        } else {
            "BIN tables directly to DuckDB"
        };
        Self::report_duckdb_progress(
            progress,
            &format!(
                "Writing {target} with {worker_count} workers ({} partitions)",
                plans.len()
            ),
        );

        let mut staged_files = Vec::new();
        let workers = if let Some(layout) = layout {
            staged_files.resize_with(worker_count, StagedDataFiles::default);
            staged_files
                .iter_mut()
                .map(|files| DataWriter::Parquet { layout, files })
                .collect()
        } else {
            con.execute_batch(
                "SET preserve_insertion_order = false;
                 SET threads = 1;",
            )?;
            (0..worker_count)
                .map(|id| duckdb_writer::Writer::new(con, id).map(DataWriter::Direct))
                .collect::<Result<Vec<_>>>()?
        };
        if let Some(report) = progress.as_mut() {
            report(DuckdbProgress::Event(ProgressEvent::DataWriteStart {
                rows: total_rows,
                partitions: plans.len(),
                workers: worker_count,
            }));
        }
        let queue = DataWriteQueue::new(plans);
        let (tx, rx) = std::sync::mpsc::channel::<DataWriteWorkerEvent>();
        std::thread::scope(|scope| -> Result<()> {
            let mut handles = Vec::with_capacity(worker_count);
            for (worker_idx, mut writer) in workers.into_iter().enumerate() {
                let worker_tx = tx.clone();
                let queue = &queue;
                handles.push(scope.spawn(move || {
                    let result = self.write_data_table_plans(
                        worker_idx,
                        queue,
                        &mut writer,
                        materialized_period_data,
                        &worker_tx,
                    );
                    if result.is_err() {
                        queue.cancel();
                    }
                    result
                }));
            }
            drop(tx);

            let completed_tables =
                Self::report_data_write_events(rx, table_progress, total_tables, progress)?;
            if layout.is_some() {
                Self::report_duckdb_progress(progress, "Finalizing external parquet files");
            }
            // Join every worker before returning the first error in worker order.
            let results = handles
                .into_iter()
                .enumerate()
                .map(|(worker_idx, handle)| {
                    handle
                        .join()
                        .map_err(|_| eyre!("Data worker {} panicked", worker_idx + 1))?
                        .map_err(|err| eyre!("Data worker {} failed: {err}", worker_idx + 1))
                })
                .collect::<Vec<_>>();
            for result in results {
                result?;
            }
            if completed_tables != total_tables {
                return Err(eyre!(
                    "Data workers stopped before all tables completed ({completed_tables}/{total_tables})"
                ));
            }
            Ok(())
        })?;

        if let Some(layout) = layout {
            Self::report_duckdb_progress(progress, "Creating external parquet data views");
            self.create_external_parquet_data_views(con, &layout.root, &staged_files, progress)?;
        }
        Ok(())
    }

    fn report_data_write_events(
        events: std::sync::mpsc::Receiver<DataWriteWorkerEvent>,
        mut table_progress: std::collections::BTreeMap<String, (usize, usize)>,
        total_tables: usize,
        progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<usize> {
        let mut report = |event| {
            if let Some(callback) = progress.as_mut() {
                callback(DuckdbProgress::Event(event));
            }
        };
        let mut completed_tables = 0;
        for event in events {
            match event {
                DataWriteWorkerEvent::Progress(event) => report(event),
                DataWriteWorkerEvent::TableCompleted {
                    worker_id,
                    index,
                    table_name,
                    keys,
                    rows,
                } => {
                    report(ProgressEvent::DataWorkerTableEnd {
                        worker_id,
                        index,
                        rows,
                    });
                    let (remaining_parts, completed_keys) = table_progress
                        .get_mut(&table_name)
                        .ok_or_else(|| eyre!("Unexpected completed table: {table_name}"))?;
                    *remaining_parts = remaining_parts.checked_sub(1).ok_or_else(|| {
                        eyre!("Too many completed partitions for table: {table_name}")
                    })?;
                    *completed_keys += keys;
                    if *remaining_parts == 0 {
                        completed_tables += 1;
                        report(ProgressEvent::DataTableStart {
                            index: completed_tables,
                            total: total_tables,
                            table_name,
                            keys: *completed_keys,
                        });
                        report(ProgressEvent::DataTableEnd);
                    }
                },
            }
        }
        Ok(completed_tables)
    }

    fn write_data_table_plans(
        &self,
        worker_id: usize,
        queue: &DataWriteQueue,
        writer: &mut DataWriter<'_>,
        materialized_period_data: Option<&MaterializedPeriodDataFiles>,
        worker_tx: &std::sync::mpsc::Sender<DataWriteWorkerEvent>,
    ) -> Result<()> {
        let send = |event| {
            worker_tx
                .send(event)
                .map_err(|_| eyre!("Data write progress receiver stopped"))
        };
        let report = |event| send(DataWriteWorkerEvent::Progress(event));
        let mut completed = 0;
        while let Some((part_id, plan)) = queue.next()? {
            let index = completed + 1;
            let keys = plan.index_ids.len();
            let rows = u64::try_from(plan.estimated_values)?;
            report(ProgressEvent::DataWorkerTableStart {
                worker_id,
                index,
                table_name: plan.table_name.clone(),
                keys,
                rows,
            })?;
            let progress = RowProgress {
                worker_id,
                index,
                sender: worker_tx.clone(),
                rows: 0,
                last_report: std::time::Instant::now(),
            };
            match writer {
                DataWriter::Direct(writer) => {
                    writer.insert(self, &plan, materialized_period_data, progress)?;
                },
                DataWriter::Parquet { layout, files } => {
                    let path = layout.part_path(&plan.table_name, part_id)?;
                    self.write_data_table_to_parquet(
                        &path,
                        &plan,
                        materialized_period_data,
                        progress,
                    )?;
                    files
                        .table_files
                        .entry(plan.table_name.clone())
                        .or_default()
                        .push(path);
                },
            }
            completed = index;
            send(DataWriteWorkerEvent::TableCompleted {
                worker_id,
                index,
                table_name: plan.table_name,
                keys,
                rows,
            })?;
        }
        report(ProgressEvent::DataWorkerFinished {
            worker_id,
            completed,
        })
    }
}
