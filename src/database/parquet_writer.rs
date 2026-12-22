use std::sync::{Arc, LazyLock};

use color_eyre::{Result, eyre::eyre};
use duckdb::arrow::{
    array::{ArrayRef, Float64Array, Int64Array},
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};

use super::{
    DuckdbProgress, ProgressEvent, data::RowProgress, plan::DataTableWritePlan, quote_ident,
    sql_string_literal,
};
use crate::solution::{
    MaterializedPeriodDataFiles, ResultGroup, ResultSeries, SERIES_CHUNK_VALUES, SolutionDataset,
};

#[derive(Debug, Default)]
pub(super) struct StagedDataFiles {
    pub(super) table_files: std::collections::BTreeMap<String, Vec<std::path::PathBuf>>,
}

pub(super) struct ExternalParquetLayout {
    pub(super) root: std::path::PathBuf,
    pub(super) table_dirs: std::collections::HashMap<String, std::path::PathBuf>,
}

impl ExternalParquetLayout {
    pub(super) fn new(run_dir: &std::path::Path, tables: &[&ResultGroup]) -> Result<Self> {
        let root = run_dir.canonicalize()?;
        let results = root.join("results");
        std::fs::create_dir(&results)?;
        let mut table_dirs = std::collections::HashMap::with_capacity(tables.len());
        let mut parents = std::collections::HashSet::new();
        for table in tables {
            // Only phase and period have fixed labels. Use the original PLEXOS
            // names for the other levels, preserving spaces and punctuation.
            let [phase, period, ..] = &table.report_path;
            let mut dir = results.clone();
            for (key, label) in [
                ("phase", phase),
                ("period", period),
                ("parent_class", &table.parent_class),
                ("collection", &table.collection),
                ("property", &table.property),
            ] {
                dir.push(format!("{key}={}", Self::partition_value(label)));
                // Reuse exact prefixes only. Exclusive creation also catches aliases
                // on case-insensitive filesystems before any worker writes data.
                if key != "property" && !parents.insert(dir.clone()) {
                    continue;
                }
                std::fs::create_dir(&dir).map_err(|err| {
                    eyre!(
                        "Cannot create Parquet partition '{}' for '{}': {err}",
                        dir.display(),
                        table.name
                    )
                })?;
            }
            table_dirs.insert(table.name.clone(), dir);
        }
        Ok(Self { root, table_dirs })
    }

    pub(super) fn partition_value(label: &str) -> String {
        // Hive readers URL-decode the value. Escape path separators, glob syntax,
        // literal percent signs, and trailing spaces/dots (reserved on Windows).
        let mut value = String::with_capacity(label.len());
        for (i, byte) in label.bytes().enumerate() {
            let reserved = (i == 0 && label == "__HIVE_DEFAULT_PARTITION__")
                || (i + 1 == label.len() && matches!(byte, b' ' | b'.'));
            if !reserved && (byte.is_ascii_alphanumeric() || b" _-.&()".contains(&byte)) {
                value.push(byte as char);
            } else {
                value.push_str(&format!("%{byte:02X}"));
            }
        }
        value
    }

    pub(super) fn part_path(&self, table: &str, part: usize) -> Result<std::path::PathBuf> {
        let dir = self
            .table_dirs
            .get(table)
            .ok_or_else(|| eyre!("Missing Parquet partition for '{table}'"))?;
        Ok(dir.join(format!("part-{part:05}.parquet")))
    }
}

static DATA_RECORD_BATCH_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new("key_id", DataType::Int64, false),
        Field::new("sample_id", DataType::Int64, false),
        Field::new("band_id", DataType::Int64, false),
        Field::new("membership_id", DataType::Int64, false),
        Field::new("block_id", DataType::Int64, false),
        Field::new("value", DataType::Float64, false),
    ]))
});

impl ResultSeries {
    fn record_batch(&self, start: u64, bytes: &[u8]) -> Result<RecordBatch> {
        let value_count = bytes.len() / 8;
        let values = Self::values(bytes).collect::<Vec<_>>();
        let first = self.first_block(start);
        let block_ids = (0..value_count)
            .map(|i| first + i as i64)
            .collect::<Vec<_>>();

        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![self.key_id; value_count])),
            Arc::new(Int64Array::from(vec![self.sample_id; value_count])),
            Arc::new(Int64Array::from(vec![self.band_id; value_count])),
            Arc::new(Int64Array::from(vec![self.membership_id; value_count])),
            Arc::new(Int64Array::from(block_ids)),
            Arc::new(Float64Array::from(values)),
        ];
        Ok(RecordBatch::try_new(
            DATA_RECORD_BATCH_SCHEMA.clone(),
            columns,
        )?)
    }
}

struct Buffer {
    batches: Vec<RecordBatch>,
    rows: usize,
    limit: usize,
}

impl Buffer {
    fn new(limit: usize) -> Self {
        Self {
            batches: Vec::new(),
            rows: 0,
            limit,
        }
    }

    fn push(
        &mut self,
        batch: RecordBatch,
        write: &mut impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        if batch.num_rows() > self.limit {
            return Err(eyre!("Record batch exceeds the row limit"));
        }
        if self.rows + batch.num_rows() > self.limit {
            self.flush(write)?;
        }
        self.rows += batch.num_rows();
        self.batches.push(batch);
        if self.rows == self.limit {
            self.flush(write)?;
        }
        Ok(())
    }

    fn flush(&mut self, write: &mut impl FnMut(RecordBatch) -> Result<()>) -> Result<()> {
        if self.batches.is_empty() {
            return Ok(());
        }
        let batch = if self.batches.len() == 1 {
            self.batches.pop().expect("one batch was checked")
        } else {
            duckdb::arrow::compute::concat_batches(&self.batches[0].schema(), &self.batches)?
        };
        self.batches.clear();
        self.rows = 0;
        write(batch)
    }
}

impl SolutionDataset {
    pub(super) fn order_parquet_series(&self, index_ids: &mut [usize]) -> Result<()> {
        // Sort whole BIN series before splitting them into files. This keeps sample
        // ranges together for batched scans without sorting the individual readings.
        let mut series = Vec::with_capacity(index_ids.len());
        for &index_id in index_ids.iter() {
            let key = self.key(self.key_index(index_id)?.key_id)?;
            series.push((
                key.sample_id,
                key.membership_id,
                key.band_id,
                key.key_id,
                index_id,
            ));
        }
        series.sort_unstable();
        for (index_id, (_, _, _, _, sorted_id)) in index_ids.iter_mut().zip(series) {
            *index_id = sorted_id;
        }
        Ok(())
    }

    pub(super) fn write_data_table_to_parquet(
        &self,
        path: &std::path::Path,
        plan: &DataTableWritePlan,
        materialized_period_data: Option<&MaterializedPeriodDataFiles>,
        mut progress: RowProgress,
    ) -> Result<()> {
        let period = self.partition_period(plan)?;
        let source = self.open_period_data(period, materialized_period_data)?;
        let mut writer = Self::open_data_parquet_writer(path)?;
        let mut write_batch = |batch: RecordBatch| {
            writer.write(&batch)?;
            progress.advance(batch.num_rows())
        };
        let mut buffer = Vec::new();
        let mut batches = Buffer::new(SERIES_CHUNK_VALUES as usize);
        for &index in &plan.index_ids {
            let series = self.data_series(index, period)?;
            let mut start = 0;
            while start < series.value_count {
                let bytes = series.read_chunk(&source, start, &mut buffer)?;
                let batch = series.record_batch(start, &buffer[..bytes])?;
                start += batch.num_rows() as u64;
                batches.push(batch, &mut write_batch)?;
            }
        }
        batches.flush(&mut write_batch)?;
        writer.close()?;
        Ok(())
    }

    fn open_data_parquet_writer(path: &std::path::Path) -> Result<ArrowWriter<std::fs::File>> {
        let file = std::fs::File::create_new(path)?;
        let writer_properties = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_max_row_group_row_count(Some(SERIES_CHUNK_VALUES as usize))
            .build();
        Ok(ArrowWriter::try_new(
            file,
            DATA_RECORD_BATCH_SCHEMA.clone(),
            Some(writer_properties),
        )?)
    }

    pub(super) fn create_external_parquet_data_views(
        &self,
        con: &mut duckdb::Connection,
        parquet_root: &std::path::Path,
        staged_files: &[StagedDataFiles],
        progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        let root = Self::path_string(parquet_root);
        con.execute_batch(&format!(
            "CREATE OR REPLACE MACRO main.plexos2duckdb_external_data_root() AS '{}';",
            sql_string_literal(&root)
        ))?;

        let files_by_table = Self::staged_files_by_table(staged_files);
        let total_views = files_by_table.len();
        for (table_idx, (table_name, files)) in files_by_table.into_iter().enumerate() {
            let view_index = table_idx + 1;
            if let Some(report) = progress.as_mut() {
                report(DuckdbProgress::Event(ProgressEvent::DataMergeTableStart {
                    index: view_index,
                    total: total_views,
                    table_name: table_name.clone(),
                }));
            }

            let table_ident = quote_ident(&table_name);
            let parquet_paths = Self::external_parquet_path_expr_list(parquet_root, &files)?;
            // The file list already selects the property. Inferring Hive keys from the
            // full path could replace real columns when a parent is named e.g. value=123.
            con.execute_batch(&format!(
                "CREATE OR REPLACE VIEW data.{table_ident} AS
                 SELECT * FROM read_parquet({parquet_paths}, hive_partitioning=false);"
            ))?;

            if let Some(report) = progress.as_mut() {
                report(DuckdbProgress::Event(ProgressEvent::DataMergeTableEnd {
                    index: view_index,
                    total: total_views,
                }));
            }
        }

        Ok(())
    }

    fn staged_files_by_table(
        staged_files: &[StagedDataFiles],
    ) -> std::collections::BTreeMap<String, Vec<std::path::PathBuf>> {
        let mut files_by_table =
            std::collections::BTreeMap::<String, Vec<std::path::PathBuf>>::new();
        for staged_file_set in staged_files {
            for (table_name, files) in &staged_file_set.table_files {
                files_by_table
                    .entry(table_name.clone())
                    .or_default()
                    .extend(files.iter().cloned());
            }
        }
        for files in files_by_table.values_mut() {
            files.sort_unstable();
        }
        files_by_table
    }

    fn external_parquet_path_expr_list(
        parquet_root: &std::path::Path,
        files: &[std::path::PathBuf],
    ) -> Result<String> {
        let mut sql_values = Vec::new();
        for file in files {
            let relative_path = file.strip_prefix(parquet_root).map_err(|err| {
                eyre!(
                    "External parquet file '{}' is not under root '{}': {}",
                    file.display(),
                    parquet_root.display(),
                    err
                )
            })?;
            let relative_path = Self::path_string(relative_path);
            sql_values.push(format!(
                "main.plexos2duckdb_external_data_root() || '/{}'",
                sql_string_literal(&relative_path)
            ));
        }
        Ok(format!("[{}]", sql_values.join(", ")))
    }

    pub(super) fn resolve_external_data_parquet_dir(
        db_path: &std::path::Path,
        parquet_dir: &std::path::Path,
    ) -> Result<std::path::PathBuf> {
        if parquet_dir.is_absolute() {
            return Ok(parquet_dir.to_path_buf());
        }
        let db_parent = db_path.parent().ok_or_else(|| {
            eyre!(
                "Could not resolve parent directory for DuckDB path '{}'",
                db_path.display()
            )
        })?;
        Ok(db_parent.join(parquet_dir))
    }

    pub(super) fn path_string(path: &std::path::Path) -> String {
        path.to_string_lossy().replace('\\', "/")
    }
}
