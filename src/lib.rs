#![doc = include_str!("../README.md")]

use std::sync::{Arc, LazyLock};

use color_eyre::{Result, eyre::eyre};
use duckdb::arrow::{
    array::{ArrayRef, Float64Array, Int64Array},
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};

mod data_batches {
    use color_eyre::{Result, eyre::eyre};
    use duckdb::arrow::record_batch::RecordBatch;

    pub(crate) struct Buffer {
        batches: Vec<RecordBatch>,
        rows: usize,
        limit: usize,
    }

    impl Buffer {
        pub(crate) fn new(limit: usize) -> Self {
            Self {
                batches: Vec::new(),
                rows: 0,
                limit,
            }
        }

        pub(crate) fn push(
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

        pub(crate) fn flush(
            &mut self,
            write: &mut impl FnMut(RecordBatch) -> Result<()>,
        ) -> Result<()> {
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
}

mod duckdb_writer {
    use std::{
        mem::MaybeUninit,
        sync::{Arc, Mutex, Weak},
    };

    use color_eyre::{Result, eyre::eyre};
    use duckdb::{core, vtab};

    use super::{
        DataSeries, DataTableWritePlan, MaterializedPeriodDataFiles, PeriodData, RowProgress,
        SolutionDataset,
    };

    // A worker runs one INSERT at a time. The database catalog is shared by all
    // connections, so each worker registers its own private, single-use input slot.
    type Pending = Mutex<Option<Cursor>>;

    pub(super) struct Writer {
        connection: duckdb::Connection,
        function: String,
        pending: Arc<Pending>,
    }

    impl Writer {
        pub(super) fn new(connection: &duckdb::Connection, id: usize) -> Result<Self> {
            let function = format!("__plexos2duckdb_scan_{id}");
            let pending = Arc::new(Pending::default());
            // A failed bind must not leave the database holding a BIN handle or
            // a progress sender while the main thread waits for the channel to close.
            connection.register_table_function_with_extra_info::<Scan, _>(
                &function,
                &Arc::downgrade(&pending),
            )?;
            Ok(Self {
                connection: connection.try_clone()?,
                function,
                pending,
            })
        }

        pub(super) fn insert(
            &mut self,
            dataset: &SolutionDataset,
            plan: &DataTableWritePlan,
            prepared: Option<&MaterializedPeriodDataFiles>,
            progress: RowProgress,
        ) -> Result<()> {
            let period = dataset.partition_period(plan)?;
            let series = plan
                .index_ids
                .iter()
                .map(|&index| dataset.data_series(index, period))
                .collect::<Result<Vec<_>>>()?;
            let cursor = Cursor {
                source: dataset.open_period_data(period, prepared)?,
                series: series.into_iter(),
                offset: 0,
                buffer: Vec::new(),
                unread: 0..0,
                progress,
            };
            let sql = format!(
                "INSERT INTO data.{} SELECT * FROM {}()",
                SolutionDataset::quote_ident(&plan.table_name),
                self.function,
            );
            let transaction = self.connection.transaction()?;
            *self
                .pending
                .lock()
                .map_err(|_| eyre!("BIN input lock poisoned"))? = Some(cursor);
            let inserted = transaction.execute(&sql, [])?;
            if inserted as u128 != plan.estimated_values {
                return Err(eyre!(
                    "Expected {} rows for '{}', inserted {inserted}",
                    plan.estimated_values,
                    plan.table_name
                ));
            }
            transaction.commit()?;
            Ok(())
        }
    }

    struct Scan;
    type Callback<T> = std::result::Result<T, Box<dyn std::error::Error>>;

    impl vtab::VTab for Scan {
        type BindData = ();
        type InitData = Mutex<Cursor>;

        fn bind(info: &vtab::BindInfo) -> Callback<()> {
            for name in [
                "key_id",
                "sample_id",
                "band_id",
                "membership_id",
                "block_id",
            ] {
                info.add_result_column(name, core::LogicalTypeId::Bigint.into());
            }
            info.add_result_column("value", core::LogicalTypeId::Double.into());
            Ok(())
        }

        fn init(info: &vtab::InitInfo) -> Callback<Self::InitData> {
            // Parallelism is already partitioned across the converter's connections.
            info.set_max_threads(1);
            // SAFETY: Writer::new registers Scan with exactly Weak<Pending>. DuckDB
            // keeps this object alive for the callback. Only owned data escapes.
            let pending = unsafe { info.get_extra_info::<Weak<Pending>>().as_ref() }
                .and_then(Weak::upgrade)
                .ok_or("BIN writer no longer available")?;
            let cursor = pending
                .lock()
                .map_err(|_| "BIN input lock poisoned")?
                .take()
                .ok_or("No pending BIN partition")?;
            Ok(Mutex::new(cursor))
        }

        fn func(
            info: &vtab::TableFunctionInfo<Self>,
            output: &mut core::DataChunkHandle,
        ) -> Callback<()> {
            let mut cursor = info
                .get_init_data()
                .lock()
                .map_err(|_| "BIN cursor lock poisoned")?;
            cursor
                .fill(output)
                .map_err(|error| error.to_string().into())
        }
    }

    struct Cursor {
        source: PeriodData,
        series: std::vec::IntoIter<DataSeries>,
        offset: u64,
        buffer: Vec<u8>,
        unread: std::ops::Range<usize>,
        progress: RowProgress,
    }

    impl Cursor {
        fn fill(&mut self, output: &mut core::DataChunkHandle) -> Result<()> {
            let [
                mut key,
                mut sample,
                mut band,
                mut membership,
                mut block,
                mut value,
            ] = std::array::from_fn(|i| output.flat_vector(i));
            // SAFETY: Scan::bind fixes the layout to five BIGINTs and one DOUBLE,
            // without projection pushdown. Each vector is borrowed exactly once.
            // The backing storage can be uninitialized until we publish the length.
            let (mut ids, blocks, values) = unsafe {
                (
                    [
                        key.as_mut_slice::<MaybeUninit<i64>>(),
                        sample.as_mut_slice::<MaybeUninit<i64>>(),
                        band.as_mut_slice::<MaybeUninit<i64>>(),
                        membership.as_mut_slice::<MaybeUninit<i64>>(),
                    ],
                    block.as_mut_slice::<MaybeUninit<i64>>(),
                    value.as_mut_slice::<MaybeUninit<f64>>(),
                )
            };
            let mut rows = 0;
            // Pack short series into the same vector. Returning zero rows would
            // tell DuckDB the entire partition ended, even for an empty series.
            while rows < values.len() {
                let Some(series) = self.series.as_slice().first() else {
                    break;
                };
                if self.offset == series.value_count {
                    self.series.next();
                    self.offset = 0;
                    continue;
                }
                if self.unread.is_empty() {
                    let bytes = series.read_chunk(&self.source, self.offset, &mut self.buffer)?;
                    self.unread = 0..bytes;
                }
                let count = (self.unread.len() / 8).min(values.len() - rows);
                let end = rows + count;
                let labels = [
                    series.key_id,
                    series.sample_id,
                    series.band_id,
                    series.membership_id,
                ];
                for (column, id) in ids.iter_mut().zip(labels) {
                    column[rows..end].fill(MaybeUninit::new(id));
                }
                let first = series.first_block(self.offset);
                for (i, slot) in blocks[rows..end].iter_mut().enumerate() {
                    slot.write(first + i as i64);
                }
                let byte_end = self.unread.start + count * 8;
                let bytes = &self.buffer[self.unread.start..byte_end];
                for (slot, decoded) in values[rows..end].iter_mut().zip(DataSeries::values(bytes)) {
                    slot.write(decoded);
                }
                self.unread.start = byte_end;
                self.offset += count as u64;
                rows = end;
            }
            output.set_len(rows);
            if rows != 0 {
                self.progress.advance(rows)?;
            }
            Ok(())
        }
    }
}

mod publication;
mod schema;
pub mod utils;
mod xml;

const DATA_APPEND_BATCH_VALUES: u64 = 262_144;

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

#[derive(Debug, Default, Clone)]
struct Unit {
    id: i64,
    value: String,
    lang_id: i64,
}

type Band = i64;

#[derive(Debug, Default, Clone)]
struct Category {
    category_id: i64,
    name: String,
    rank: i64,
    class_id: i64,
}

#[derive(Debug, Default, Clone)]
struct Membership {
    membership_id: i64,
    parent_class_id: i64,
    child_class_id: i64,
    collection_id: i64,
    parent_object_id: i64,
    child_object_id: i64,
    // additional metadata
    collection_idx: usize,
}

#[derive(Debug, Default, Clone)]
struct Model {
    model_id: i64,
    name: String,
}

#[derive(Debug, Default, Clone)]
struct Object {
    object_id: i64,
    name: String,
    index: i64,
    show: bool,
    class_id: i64,
    category_id: i64,
}

#[derive(Debug, Default, Clone)]
struct Class {
    class_id: i64,
    name: String,
    class_group_id: i64,
}

#[derive(Debug, Default, Clone)]
struct ClassGroup {
    class_group_id: i64,
    name: String,
}

#[derive(Debug, Default, Clone, Hash, PartialEq, Eq)]
struct Collection {
    collection_id: i64,
    name: String,
    lang_id: i64,
    complement_name: Option<String>,
    parent_class_id: i64,
    child_class_id: i64,
    // additional metadata
    n_members: usize,
}

#[derive(Debug, Clone)]
struct Period0 {
    interval_id: i64,
    datetime: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
struct Period1 {
    day_id: i64,
    date: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
struct Period2 {
    week_id: i64,
    week_ending: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
struct Period3 {
    month_id: i64,
    month_beginning: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
struct Period4 {
    fiscal_year_id: i64,
    year_ending: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
struct Period6 {
    hour_id: i64,
    datetime: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
struct Period7 {
    quarter_id: i64,
    quarter_beginning: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
enum PeriodType {
    Interval(Period0),
    Day(Period1),
    Week(Period2),
    Month(Period3),
    Year(Period4),
    Hour(Period6),
    Quarter(Period7),
}

impl PeriodType {
    fn name(&self) -> String {
        match self {
            PeriodType::Interval(_) => "Interval".to_string(),
            PeriodType::Day(_) => "Day".to_string(),
            PeriodType::Week(_) => "Week".to_string(),
            PeriodType::Month(_) => "Month".to_string(),
            PeriodType::Year(_) => "Year".to_string(),
            PeriodType::Hour(_) => "Hour".to_string(),
            PeriodType::Quarter(_) => "Quarter".to_string(),
        }
    }

    fn datetime(&self) -> chrono::DateTime<chrono::Utc> {
        match self {
            PeriodType::Interval(p) => p.datetime,
            PeriodType::Day(p) => p.date,
            PeriodType::Week(p) => p.week_ending,
            PeriodType::Month(p) => p.month_beginning,
            PeriodType::Year(p) => p.year_ending,
            PeriodType::Hour(p) => p.datetime,
            PeriodType::Quarter(p) => p.quarter_beginning,
        }
    }
}

// Discriminants are PLEXOS phase IDs, which also number the t_phase_N tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Phase {
    LT = 1,
    PASA = 2,
    MT = 3,
    ST = 4,
}

impl Phase {
    fn from_id(phase_id: i64) -> Result<Self> {
        match phase_id {
            1 => Ok(Self::LT),
            2 => Ok(Self::PASA),
            3 => Ok(Self::MT),
            4 => Ok(Self::ST),
            _ => Err(eyre!(
                "Unknown phase_id {phase_id}; expected 1 (LT), 2 (PASA), 3 (MT), or 4 (ST)"
            )),
        }
    }

    fn id(self) -> i64 {
        self as i64
    }

    fn name(self) -> &'static str {
        match self {
            Self::LT => "LT",
            Self::PASA => "PASA",
            Self::MT => "MT",
            Self::ST => "ST",
        }
    }
}

#[derive(Debug, Default, Clone)]
struct Sample {
    sample_id: i64,
    name: Option<String>,
}

#[derive(Debug, Default, Clone)]
struct SampleWeight {
    sample_id: i64,
    phase_id: i64,
    weight: f64,
}

#[derive(Debug, Default, Clone)]
struct Timeslice {
    timeslice_id: i64,
    name: String,
}

#[derive(Debug, Default, Clone)]
struct Key {
    key_id: i64,
    phase_id: i64,
    // period_type_id is 1 for summary keys and 0 for non-summary keys
    // renamed to is_summary for clarity
    is_summary: bool,
    band_id: i64,
    membership_id: i64,
    model_id: i64,
    property_id: i64,
    sample_id: i64,
    timeslice_id: i64,
}

type PeriodTypeId = i64;
type KeyId = i64;

#[derive(Debug, Default, Clone)]
struct KeyIndex {
    key_id: KeyId,                // key_id
    period_type_id: PeriodTypeId, // period_type_id
    length: u64,                  // in 8-byte (64-bit float) increments
    position: u64,                // bytes from binary file start
    period_offset: i64,           // temporal data offset (if any) in stored times
}

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
struct DataTableKey {
    phase: Phase,
    period_type_id: i64,
    collection_id: i64,
    property_id: i64,
    is_summary: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct DataTable {
    key: DataTableKey,
    name: String,
    report_path: [String; 5],
    parent_class_id: i64,
    parent_class: String,
    child_class_id: i64,
    child_class: String,
    collection: String,
    property: String,
    index_ids: Vec<usize>,
}

#[derive(Debug, Default, Clone)]
struct AttributeData {
    object_id: Option<i64>,
    attribute_id: i64,
    value: f64,
}

#[derive(Debug, Default, Clone)]
struct Attribute {
    attribute_id: i64,
    name: String,
    description: String,
    lang_id: i64,
    class_id: i64,
}

#[derive(Debug, Default, Clone, Hash, PartialEq, Eq)]
struct Property {
    property_id: i64,
    name: String,
    summary_name: String,
    lang_id: i64,
    enum_id: i64,
    is_multi_band: bool,
    is_period: bool,
    is_summary: bool,
    unit_id: i64,
    summary_unit_id: i64,
    collection_id: i64,
    // additional metadata
    band_id: i64,
}

impl Property {
    fn property_name(&self) -> &str {
        &self.name
    }

    fn summary_name(&self) -> &str {
        if self.is_summary {
            &self.summary_name
        } else {
            &self.name
        }
    }
}

#[derive(Debug, Default, Clone)]
struct CustomColumn {
    column_id: i64,
    name: String,
    position: i64,
    class_id: i64,
}

#[derive(Debug, Default, Clone)]
struct MemoObject {
    value: String,
    column_id: i64,
    object_id: i64,
}

#[derive(Debug)]
struct ZipXmlSource {
    identity: utils::FileIdentity,
    archive: zip::ZipArchive<std::fs::File>,
    index: usize,
    plexos_param_index: Option<usize>,
}

#[derive(Debug, Clone)]
struct ZipPeriodData {
    archive_file: Arc<std::fs::File>,
    data_start: u64,
    data_len: u64,
    index: usize,
    name: String,
}

impl ZipPeriodData {
    /// Random-access reads bypass the ZIP reader's CRC check, so stream the entry once
    /// through it (constant memory, nothing written to disk) before trusting its bytes.
    fn verify_checksum(&self) -> Result<()> {
        let mut archive = zip::ZipArchive::new(self.archive_file.try_clone()?)?;
        let mut file = archive.by_index(self.index)?;
        if file.data_start() != Some(self.data_start) || file.size() != self.data_len {
            return Err(eyre!(
                "Stored BIN file '{}' changed while converting the ZIP archive",
                self.name
            ));
        }
        let verified = std::io::copy(&mut file, &mut std::io::sink()).map_err(|error| {
            eyre!(
                "Stored BIN file '{}' failed ZIP integrity check: {error}",
                self.name
            )
        })?;
        if verified != self.data_len {
            return Err(eyre!(
                "Stored BIN file '{}' length mismatch: ZIP directory says {} bytes, read {} bytes",
                self.name,
                self.data_len,
                verified
            ));
        }
        Ok(())
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
        let read_len = u64::try_from(buf.len()).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "buffer length does not fit in u64",
            )
        })?;
        let end_offset = offset.checked_add(read_len).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "period data read offset overflow",
            )
        })?;

        if end_offset > self.data_len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "period data read exceeds ZIP entry bounds",
            ));
        }

        let archive_offset = self.data_start.checked_add(offset).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "archive read offset overflow",
            )
        })?;

        SolutionDataset::read_exact_at(&self.archive_file, archive_offset, buf)
    }
}

#[derive(Debug)]
struct CompressedZipPeriodData {
    archive_file: Arc<std::fs::File>,
    data_len: u64,
    name: String,
}

impl CompressedZipPeriodData {
    fn read_exact_at(&self, _offset: u64, _buf: &mut [u8]) -> std::io::Result<()> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "compressed ZIP period data must be materialized before reading",
        ))
    }

    fn materialize_to(&self, path: &std::path::Path) -> Result<()> {
        let mut archive = zip::ZipArchive::new(self.archive_file.try_clone()?)?;
        let mut file = archive.by_name(&self.name)?;
        let mut output = std::fs::File::create(path)?;
        let copied = std::io::copy(&mut file, &mut output)?;
        if copied != self.data_len {
            return Err(eyre!(
                "Materialized BIN file '{}' length mismatch: ZIP directory says {} bytes, copied {} bytes",
                self.name,
                self.data_len,
                copied
            ));
        }
        Ok(())
    }
}

struct DataSeries {
    key_id: i64,
    sample_id: i64,
    band_id: i64,
    membership_id: i64,
    position: u64,
    value_count: u64,
    period_offset: i64,
}

enum DataWriter<'a> {
    Direct(duckdb_writer::Writer),
    Parquet {
        layout: &'a ExternalParquetLayout,
        files: &'a mut StagedDataFiles,
    },
}

#[derive(Debug, Default)]
struct StagedDataFiles {
    table_files: std::collections::BTreeMap<String, Vec<std::path::PathBuf>>,
}

struct ExternalParquetLayout {
    root: std::path::PathBuf,
    table_dirs: std::collections::HashMap<String, std::path::PathBuf>,
}

impl ExternalParquetLayout {
    fn new(run_dir: &std::path::Path, tables: &[&DataTable]) -> Result<Self> {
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

    fn partition_value(label: &str) -> String {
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

    fn part_path(&self, table: &str, part: usize) -> Result<std::path::PathBuf> {
        let dir = self
            .table_dirs
            .get(table)
            .ok_or_else(|| eyre!("Missing Parquet partition for '{table}'"))?;
        Ok(dir.join(format!("part-{part:05}.parquet")))
    }
}

impl MaterializedPeriodDataFiles {
    fn new(dir: tempfile::TempDir, files: std::collections::BTreeMap<i64, std::fs::File>) -> Self {
        Self { _dir: dir, files }
    }

    fn get(&self, period_type_id: i64) -> Option<&std::fs::File> {
        self.files.get(&period_type_id)
    }
}

impl DataSeries {
    fn read_chunk(&self, source: &PeriodData, start: u64, buffer: &mut Vec<u8>) -> Result<usize> {
        // Keep BIN reads large even when DuckDB asks for only one vector at a time.
        let count = (self.value_count - start).min(DATA_APPEND_BATCH_VALUES);
        let bytes = usize::try_from(count * 8)?;
        if buffer.len() < bytes {
            buffer.resize(bytes, 0);
        }
        let offset = self.position + start * 8;
        source
            .read_exact_at(offset, &mut buffer[..bytes])
            .map_err(|err| {
                eyre!(
                    "Failed reading period data for key_id {} at byte offset {offset}: {err}",
                    self.key_id
                )
            })?;
        Ok(bytes)
    }

    fn first_block(&self, start: u64) -> i64 {
        // PLEXOS block IDs are one-based. data_series checked the last block.
        self.period_offset + start as i64 + 1
    }

    fn values(bytes: &[u8]) -> impl ExactSizeIterator<Item = f64> {
        let (values, remainder) = bytes.as_chunks::<8>();
        debug_assert!(remainder.is_empty());
        values.iter().copied().map(f64::from_le_bytes)
    }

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

#[derive(Debug)]
enum PeriodData {
    File(std::fs::File),
    ZipEntry(ZipPeriodData),
    CompressedZipEntry(CompressedZipPeriodData),
}

impl PeriodData {
    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
        match self {
            Self::File(file) => SolutionDataset::read_exact_at(file, offset, buf),
            Self::ZipEntry(entry) => entry.read_exact_at(offset, buf),
            Self::CompressedZipEntry(entry) => entry.read_exact_at(offset, buf),
        }
    }
}

/// Container for all PLEXOS solution data
#[derive(Debug, Default)]
pub struct SolutionDataset {
    file: std::path::PathBuf,
    model_name_override: String,
    attribute_data: Vec<AttributeData>,
    attribute: indexmap::IndexMap<i64, Attribute>,
    band: indexmap::IndexMap<i64, Band>,
    category: indexmap::IndexMap<i64, Category>,
    class_group: indexmap::IndexMap<i64, ClassGroup>,
    class: indexmap::IndexMap<i64, Class>,
    collection: indexmap::IndexMap<i64, Collection>,
    membership: indexmap::IndexMap<i64, Membership>,
    config: indexmap::IndexMap<String, Option<String>>,
    key_index: Vec<KeyIndex>,
    key: indexmap::IndexMap<i64, Key, ahash::RandomState>,
    model: indexmap::IndexMap<i64, Model>,
    object: indexmap::IndexMap<i64, Object>,
    period: std::collections::HashMap<String, indexmap::IndexMap<i64, PeriodType>>,
    property: indexmap::IndexMap<i64, Property>,
    // interval_id -> period_id, for each phase that has records
    phase: std::collections::BTreeMap<Phase, indexmap::IndexMap<i64, i64>>,
    sample: indexmap::IndexMap<i64, Sample>,
    sample_weight: Vec<SampleWeight>,
    timeslice: indexmap::IndexMap<i64, Timeslice>,
    unit: indexmap::IndexMap<i64, Unit>,
    memo_object: Vec<MemoObject>,
    custom_column: indexmap::IndexMap<i64, CustomColumn>,
    period_data: indexmap::IndexMap<i64, PeriodData>,
    simulation_log: Option<String>,
    run_stats: Option<String>,
    plexos_param_xml: Option<String>,
    // calculated fields
    // (block_id, datetime) rows per "{phase}__{period}" block, ordered so DDL order is stable
    timestamp_block: std::collections::BTreeMap<String, Vec<(i64, chrono::DateTime<chrono::Utc>)>>,
    data_tables: Vec<DataTable>,
    table_units_mapping: std::collections::HashMap<String, (String, i64)>,
    // Files this dataset was read from; the DuckDB output must never replace one of them.
    source_files: Vec<utils::FileIdentity>,
}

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

#[derive(Debug, Clone)]
struct DataTableWritePlan {
    table_name: String,
    index_ids: Vec<usize>,
    estimated_values: u128,
}

struct DataWriteQueue {
    plans: std::sync::Mutex<std::vec::IntoIter<(usize, DataTableWritePlan)>>,
    cancelled: std::sync::atomic::AtomicBool,
}

impl DataWriteQueue {
    fn new(plans: Vec<DataTableWritePlan>) -> Self {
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

    fn next(&self) -> Result<Option<(usize, DataTableWritePlan)>> {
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

#[derive(Debug)]
struct MaterializedPeriodDataFiles {
    _dir: tempfile::TempDir,
    files: std::collections::BTreeMap<i64, std::fs::File>,
}

struct RowProgress {
    worker_id: usize,
    index: usize,
    sender: std::sync::mpsc::Sender<DataWriteWorkerEvent>,
    rows: u64,
    last_report: std::time::Instant,
}

impl RowProgress {
    fn advance(&mut self, count: usize) -> Result<()> {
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

/// DuckDB derives its catalog from the first nonempty part of the filename.
/// If it matches a generated schema, two-part references such as `data.t`
/// become ambiguous. Embedding a catalog in views would break reattachment.
pub fn validate_duckdb_output_path(db_path: &std::path::Path) -> Result<()> {
    let Some(name) = db_path.file_name() else {
        return Ok(());
    };
    let name = name.to_string_lossy();
    let Some(catalog) = name.split('.').find(|part| !part.is_empty()) else {
        return Ok(());
    };
    for schema in ["data", "raw", "processed", "report"] {
        if catalog.eq_ignore_ascii_case(schema) {
            return Err(eyre!(
                "Unsupported DuckDB output file name {name:?}. The catalog {catalog:?} makes references to the `{schema}` schema ambiguous. Choose a name such as solution.duckdb"
            ));
        }
    }
    Ok(())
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

    pub fn run(mut self) -> Result<()> {
        let mut report = self.report.take();
        let mut progress = self.progress.take();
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
        let combined_opt = if has_callbacks {
            Some(&mut combined as &mut dyn FnMut(DuckdbProgress))
        } else {
            None
        };
        self.dataset.to_duckdb_impl(
            &self.db_path,
            combined_opt,
            self.data_write_threads,
            self.data_table_name_pattern.as_ref(),
            self.external_data_parquet_dir.as_deref(),
            self.overwrite,
        )
    }
}

impl SolutionDataset {
    fn with_duckdb_step<R>(
        progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
        index: &mut usize,
        total: usize,
        label: &str,
        f: impl FnOnce(&mut Option<&mut dyn FnMut(DuckdbProgress)>) -> Result<R>,
    ) -> Result<R> {
        *index += 1;
        if let Some(report) = progress.as_mut() {
            report(DuckdbProgress::Event(ProgressEvent::DataTableStart {
                index: *index,
                total,
                table_name: label.to_string(),
                keys: 0,
            }));
        }
        let result = f(progress);
        if let Some(report) = progress.as_mut() {
            report(DuckdbProgress::Event(ProgressEvent::DataTableEnd));
        }
        result
    }

    fn report_duckdb_progress(progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>, msg: &str) {
        if let Some(report) = progress.as_mut() {
            report(DuckdbProgress::Report(msg.to_string()));
        }
    }

    fn report_progress(progress: &mut Option<&mut dyn FnMut(&str)>, msg: &str) {
        if let Some(report) = progress.as_mut() {
            report(msg);
        }
    }

    /// Override the model name used for metadata and, if set before loading, ZIP entry selection.
    pub fn with_model_name(mut self, model_name: String) -> Self {
        if !model_name.is_empty() {
            self.model_name_override = model_name;
        }
        self
    }

    /// Use the explicit override or the sole distinct nonblank `t_model` name.
    /// For missing or ambiguous names, fall back to the source stem, if available.
    pub fn model_name(&self) -> &str {
        if !self.model_name_override.is_empty() {
            return &self.model_name_override;
        }
        let mut names = self
            .model
            .values()
            .map(|model| model.name.as_str())
            .filter(|name| !name.trim().is_empty());
        if let Some(name) = names.next()
            && names.all(|other| other == name)
        {
            return name;
        }

        let stem = self
            .file
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        stem.strip_prefix("Model ")
            .and_then(|s| s.strip_suffix(" Solution"))
            .or_else(|| stem.strip_prefix("Model_")?.strip_suffix("_Solution"))
            .unwrap_or(stem)
    }

    pub fn with_period_data(mut self, period_data: indexmap::IndexMap<i64, std::fs::File>) -> Self {
        self.period_data = period_data
            .into_iter()
            .map(|(k, v)| (k, PeriodData::File(v)))
            .collect();
        self
    }

    pub fn with_file<P: AsRef<std::path::Path>>(mut self, path: P) -> Self {
        self.file = path.as_ref().to_path_buf();
        self
    }

    pub fn with_simulation_log(mut self, log: String) -> Self {
        if log.is_empty() {
            return self;
        }
        self.simulation_log = Some(log);
        self
    }

    pub fn with_run_stats(mut self, run_stats: String) -> Self {
        if run_stats.is_empty() {
            return self;
        }
        self.run_stats = Some(run_stats);
        self
    }

    fn is_valid_bin_filename(name: &str) -> Option<i64> {
        // Only allow specific pattern: t_data_[digits].BIN
        // Returns the digit if valid, None otherwise
        lazy_static::lazy_static! {
            static ref RE: regex::Regex = regex::Regex::new(r"^t_data_(\d+)\.BIN$").unwrap();
        }

        RE.captures(name)
            .and_then(|cap| cap.get(1))
            .and_then(|m| m.as_str().parse::<i64>().ok())
    }

    pub fn with_zip_file<P: AsRef<std::path::Path>>(self, path: P) -> Result<Self> {
        self.with_zip_file_impl(path, None)
    }

    pub fn with_zip_file_with_progress<P: AsRef<std::path::Path>>(
        self,
        path: P,
        report: &mut dyn FnMut(&str),
    ) -> Result<Self> {
        self.with_zip_file_impl(path, Some(report))
    }

    fn read_zip_archive(
        path: &std::path::Path,
        model_name: &str,
        report: &mut Option<&mut dyn FnMut(&str)>,
    ) -> Result<(ZipXmlSource, indexmap::IndexMap<i64, PeriodData>)> {
        Self::report_progress(report, "Opening ZIP archive");
        let archive_file = Arc::new(std::fs::File::open(path)?);

        let zip_stem = path
            .file_stem()
            .ok_or_else(|| eyre!("Invalid zip file name"))?
            .to_string_lossy()
            .to_string();

        let mut archive = zip::ZipArchive::new(archive_file.try_clone()?)?;

        Self::report_progress(report, "Selecting XML inside ZIP archive");
        #[derive(PartialEq, Eq, PartialOrd, Ord)]
        enum XmlMatch {
            ZipStem,
            ModelName,
            Other,
        }
        let mut xml_candidates = Vec::new();
        let mut plexos_param_index = None;

        let model_name = if model_name.is_empty() {
            zip_stem
                .trim_start_matches("Model ")
                .trim_end_matches(" Solution")
        } else {
            model_name
        }
        .to_lowercase();

        for i in 0..archive.len() {
            let file = archive.by_index(i)?;
            let file_name = file.name()?.into_owned();
            let file_name_lower = file_name.to_lowercase();
            if file_name_lower.rsplit('/').next() == Some("plexos_param.xml") {
                if plexos_param_index.replace(i).is_some() {
                    return Err(eyre!(
                        "Multiple PLEXOS_Param.xml files found in the ZIP archive"
                    ));
                }
                continue;
            }
            if file_name_lower.ends_with(".xml") {
                let stem = std::path::Path::new(&file_name)
                    .file_stem()
                    .unwrap_or_default()
                    .to_string_lossy();
                let priority = if stem == zip_stem {
                    XmlMatch::ZipStem
                } else if !model_name.is_empty() && stem.to_lowercase().contains(&model_name) {
                    XmlMatch::ModelName
                } else {
                    XmlMatch::Other
                };
                xml_candidates.push((priority, i));
            }
        }

        // Probe only through the root, in filename priority then archive order.
        xml_candidates.sort_unstable();
        let mut solution_xml_index = None;
        for (priority, index) in xml_candidates {
            let mut file = archive.by_index(index)?;
            if xml::has_solution_root(std::io::BufReader::new(&mut file))? {
                if priority != XmlMatch::ZipStem {
                    eprintln!(
                        "Warning: Expected solution XML named '{zip_stem}.xml', using '{}' instead.",
                        file.name()?
                    );
                }
                solution_xml_index = Some(index);
                break;
            }
        }
        let xml_index_to_use = solution_xml_index.ok_or_else(|| {
            eyre!("No XML file with a SolutionDataset root found in the ZIP archive")
        })?;

        Self::report_progress(report, "Indexing BIN files");
        let mut period_data = indexmap::IndexMap::new();

        let archive_len = archive.len();
        for i in 0..archive_len {
            let file = archive.by_index(i)?;
            let name = file.name()?.into_owned();

            if let Some(digit) = Self::is_valid_bin_filename(&name) {
                if file.compression() == zip::CompressionMethod::Stored {
                    let data_start = file.data_start().ok_or_else(|| {
                        eyre!("ZIP entry '{}' is missing a data start offset", name)
                    })?;
                    if file.compressed_size() != file.size() {
                        return Err(eyre!(
                            "Stored BIN file '{}' has inconsistent ZIP sizes: {} compressed, {} uncompressed",
                            name,
                            file.compressed_size(),
                            file.size()
                        ));
                    }
                    let entry = ZipPeriodData {
                        archive_file: archive_file.clone(),
                        data_start,
                        data_len: file.size(),
                        index: i,
                        name,
                    };
                    period_data.insert(digit, PeriodData::ZipEntry(entry));
                    continue;
                }

                if file.compression() != zip::CompressionMethod::Deflated {
                    return Err(eyre!(
                        "BIN file '{}' uses unsupported ZIP compression method {:?}; only stored and deflated BIN entries can be converted",
                        name,
                        file.compression()
                    ));
                }

                let entry = CompressedZipPeriodData {
                    archive_file: archive_file.clone(),
                    data_len: file.size(),
                    name,
                };
                period_data.insert(digit, PeriodData::CompressedZipEntry(entry));
            }
        }

        Ok((
            ZipXmlSource {
                identity: utils::FileIdentity::of_file(&archive_file)?,
                archive,
                index: xml_index_to_use,
                plexos_param_index,
            },
            period_data,
        ))
    }

    fn with_zip_file_impl<P: AsRef<std::path::Path>>(
        self,
        path: P,
        mut report: Option<&mut dyn FnMut(&str)>,
    ) -> Result<Self> {
        let path = path.as_ref();
        let (mut source, period_data) =
            Self::read_zip_archive(path, &self.model_name_override, &mut report)?;
        let plexos_param_xml = if let Some(index) = source.plexos_param_index {
            Self::report_progress(&mut report, "Reading PLEXOS_Param.xml from ZIP archive");
            Some(
                std::io::read_to_string(source.archive.by_index(index)?)
                    .map_err(|error| eyre!("Failed to read PLEXOS_Param.xml: {error}"))?,
            )
        } else {
            None
        };
        Self::report_progress(&mut report, "Reading XML from ZIP archive");
        let file = source.archive.by_index(source.index)?;
        let mut dataset = self
            .with_file(path)
            .with_xml_reader_impl(std::io::BufReader::new(file), report)?;
        dataset.source_files.push(source.identity);
        dataset.period_data = period_data;
        dataset.plexos_param_xml = plexos_param_xml;
        Ok(dataset)
    }

    pub fn with_xml_file<P: AsRef<std::path::Path>>(self, path: P) -> Result<Self> {
        self.with_xml_file_impl(path, None)
    }

    pub fn with_xml_file_with_progress<P: AsRef<std::path::Path>>(
        self,
        path: P,
        report: &mut dyn FnMut(&str),
    ) -> Result<Self> {
        self.with_xml_file_impl(path, Some(report))
    }

    fn with_xml_file_impl<P: AsRef<std::path::Path>>(
        self,
        path: P,
        mut report: Option<&mut dyn FnMut(&str)>,
    ) -> Result<Self> {
        let path = path.as_ref();
        Self::report_progress(&mut report, "Reading XML file");
        let file = std::fs::File::open(path)?;
        let identity = utils::FileIdentity::of_file(&file)?;
        Self::report_progress(&mut report, "Parsing XML");
        let mut dataset = self
            .with_file(path)
            .with_xml_reader_impl(std::io::BufReader::new(file), report)?;

        dataset.source_files.push(identity);

        // Probe only periods referenced by this XML. Missing BINs are fine for
        // summaries; conversion checks the periods needed by its selected tables.
        let periods = dataset
            .data_tables
            .iter()
            .map(|table| table.key.period_type_id)
            .collect::<std::collections::BTreeSet<_>>();
        for id in periods {
            if id < 0 || dataset.period_data.contains_key(&id) {
                continue;
            }
            let bin = path.with_file_name(format!("t_data_{id}.BIN"));
            match bin.metadata() {
                Ok(metadata) if !metadata.is_file() => continue,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(eyre!("Cannot inspect {}: {err}", bin.display())),
                Ok(_) => {},
            }
            let file = std::fs::File::open(&bin)
                .map_err(|err| eyre!("Cannot open {}: {err}", bin.display()))?;
            dataset.period_data.insert(id, PeriodData::File(file));
        }
        Ok(dataset)
    }

    pub fn with_xml_string(self, xml: &str) -> Result<Self> {
        self.with_xml_reader_impl(xml.as_bytes(), None)
    }

    fn update_data_tables(&mut self) -> Result<()> {
        let mut groups: indexmap::IndexMap<DataTableKey, Vec<usize>, ahash::RandomState> =
            Default::default();
        let mut keys = self.key.values().peekable();

        for (index_id, ki) in self.key_index.iter().enumerate() {
            let key_id = ki.key_id;
            while keys.peek().is_some_and(|key| key.key_id < key_id) {
                keys.next();
            }
            let key = keys
                .peek()
                .copied()
                .filter(|key| key.key_id == key_id)
                .ok_or_else(|| eyre!("Key with {key_id} not found"))?;
            let membership = self.membership(key.membership_id)?;
            let table_key = DataTableKey {
                phase: Phase::from_id(key.phase_id)?,
                period_type_id: ki.period_type_id,
                collection_id: membership.collection_id,
                property_id: key.property_id,
                is_summary: key.is_summary,
            };
            // Distinct source series can have identical labels, so group by IDs first.
            groups.entry(table_key).or_default().push(index_id);
        }

        let mut data_tables = Vec::with_capacity(groups.len());
        let mut units_mapping = std::collections::HashMap::with_capacity(groups.len());
        let mut used_names = std::collections::HashMap::with_capacity(groups.len());
        for (table_key, index_ids) in groups {
            let phase_name = table_key.phase.name();
            let period_name = self.period_name(table_key.period_type_id);
            let collection = self.collection(table_key.collection_id)?;
            let parent_class = self.class(collection.parent_class_id)?;
            let child_class = self.class(collection.child_class_id)?;
            let property = self.property(table_key.property_id)?;
            let property_name = if table_key.is_summary {
                property.summary_name()
            } else {
                property.property_name()
            };

            let report_path = [
                phase_name,
                period_name,
                &parent_class.name,
                &collection.name,
                property_name,
            ]
            .map(Self::result_name_segment);
            if report_path.iter().any(String::is_empty) {
                return Err(eyre!("Empty result table name segment for {table_key:?}"));
            }
            let name = report_path.join("__");

            // DuckDB folds ASCII case even for quoted identifiers.
            if let Some(previous_key) = used_names.insert(name.to_ascii_lowercase(), table_key) {
                return Err(eyre!(
                    "Result table name '{name}' is ambiguous: {previous_key:?} and {table_key:?}"
                ));
            }

            let index_id = index_ids
                .last()
                .ok_or_else(|| eyre!("No key indexes for {name}"))?;
            let unit_id = if property.is_summary {
                property.summary_unit_id
            } else {
                property.unit_id
            };
            units_mapping.insert(
                name.clone(),
                (
                    self.unit(unit_id)?.value.clone(),
                    self.key_index(*index_id)?.period_offset,
                ),
            );
            data_tables.push(DataTable {
                key: table_key,
                name,
                report_path,
                parent_class_id: parent_class.class_id,
                parent_class: parent_class.name.clone(),
                child_class_id: child_class.class_id,
                child_class: child_class.name.clone(),
                collection: collection.name.clone(),
                property: property_name.to_owned(),
                index_ids,
            });
        }
        self.data_tables = data_tables;
        self.table_units_mapping = units_mapping;
        Ok(())
    }

    fn result_name_segment(label: &str) -> String {
        // Reserve double underscores for path boundaries, even when labels contain repeated separators.
        label
            .split(|c: char| c.is_whitespace() || c == '-' || c == '_')
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("_")
    }

    pub fn to_duckdb<P: AsRef<std::path::Path>>(&self, db_path: P) -> DuckdbBuilder<'_> {
        DuckdbBuilder::new(self, db_path)
    }

    fn to_duckdb_impl<P: AsRef<std::path::Path>>(
        &self,
        db_path: P,
        mut progress: Option<&mut dyn FnMut(DuckdbProgress)>,
        data_write_threads: Option<usize>,
        data_table_name_pattern: Option<&regex::Regex>,
        external_data_parquet_dir: Option<&std::path::Path>,
        overwrite: bool,
    ) -> Result<()> {
        let db_path = db_path.as_ref();
        self.ensure_output_is_not_source(db_path)?;
        validate_duckdb_output_path(db_path)?;
        // Avoid doing a large conversion when publication would already be unsafe.
        // Repeat this check at publication, under the destination lock if replacing.
        Self::check_destination_wal(db_path)?;
        // Use the same selection for the storage, report views, and result catalog.
        let data_tables = self
            .data_tables
            .iter()
            .filter(|table| {
                data_table_name_pattern.is_none_or(|pattern| pattern.is_match(&table.name))
            })
            .collect::<Vec<_>>();
        let progress_steps = Self::duckdb_progress_step_plan();
        let total_steps = progress_steps.len();
        let mut progress_steps_iter = progress_steps.iter();
        let mut next_progress_step = || {
            *progress_steps_iter
                .next()
                .expect("duckdb progress plan and execution are out of sync")
        };
        let mut step_index = 0;
        let mut direct_stage_dir = None;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        let mut con = Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |_progress| {
                let (con, stage_dir) = Self::open_duckdb_write_connection(db_path)?;
                direct_stage_dir = Some(stage_dir);
                Ok(con)
            },
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |_progress| {
                con.execute_batch("SET preserve_insertion_order = false;")?;
                Ok(())
            },
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |_progress| {
                con.execute_batch("CREATE SCHEMA IF NOT EXISTS raw;")?;
                Ok(())
            },
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_metadata(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_config(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_plexos_parameters(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_memberships(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_collections(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_classes(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_class_groups(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_categories(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_bands(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_models(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_objects(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_keys(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_key_indexes(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_properties(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_timeslices(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_samples(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_units(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_memo_objects(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_custom_columns(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_attribute_data(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_attributes(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| self.populate_table_timestamps_block(&mut con, progress),
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        let external_run_dir = Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |progress| {
                self.populate_table_data(
                    &mut con,
                    progress,
                    data_write_threads,
                    &data_tables,
                    db_path,
                    external_data_parquet_dir,
                )
            },
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |_progress| {
                self.create_processed_views(&mut con)?;
                Ok(())
            },
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |_progress| {
                self.populate_result_tables(&mut con, &data_tables)?;
                self.create_report_views(&mut con, &data_tables)
            },
        )?;

        let label = next_progress_step();
        Self::report_duckdb_progress(&mut progress, label);
        let stage_dir = direct_stage_dir
            .take()
            .expect("staging tempdir must be initialized before persist step");
        Self::with_duckdb_step(
            &mut progress,
            &mut step_index,
            total_steps,
            label,
            |_progress| {
                Self::persist_duckdb_database(con, stage_dir, db_path, overwrite)?;
                // Once the database is published, its views need these files to stay put.
                if let Some(run_dir) = external_run_dir {
                    let _ = run_dir.keep();
                }
                Ok(())
            },
        )?;

        Ok(())
    }

    fn duckdb_progress_step_plan() -> &'static [&'static str] {
        &[
            "Initializing DuckDB",
            "Configuring DuckDB session",
            "Creating raw schema",
            "Writing metadata",
            "Writing config",
            "Writing PLEXOS parameters",
            "Writing memberships",
            "Writing collections",
            "Writing classes",
            "Writing class groups",
            "Writing categories",
            "Writing bands",
            "Writing models",
            "Writing objects",
            "Writing keys",
            "Writing key indexes",
            "Writing properties",
            "Writing timeslices",
            "Writing samples",
            "Writing units",
            "Writing memo objects",
            "Writing custom columns",
            "Writing attribute data",
            "Writing attributes",
            "Writing timestamp blocks",
            "Writing time series data",
            "Creating processed views",
            "Creating result catalog and report views",
            "Persisting DuckDB database",
        ]
    }

    fn populate_table_data(
        &self,
        con: &mut duckdb::Connection,
        progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
        data_write_threads: Option<usize>,
        data_tables: &[&DataTable],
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

        let staging_parent = Self::duckdb_staging_parent(db_path);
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

    fn build_data_table_plans(
        &self,
        data_tables: &[&DataTable],
    ) -> Result<Vec<DataTableWritePlan>> {
        let mut plans = Vec::with_capacity(data_tables.len());
        for table in data_tables {
            let mut estimated_values = 0u128;
            for index_id in &table.index_ids {
                let length = self.key_index(*index_id)?.length;
                estimated_values = estimated_values
                    .checked_add(u128::from(length))
                    .ok_or_else(|| {
                        eyre!(
                            "Estimated workload overflow for table '{}' while planning data writes",
                            table.name
                        )
                    })?;
            }

            plans.push(DataTableWritePlan {
                table_name: table.name.clone(),
                index_ids: table.index_ids.clone(),
                estimated_values,
            });
        }

        plans.sort_by(|a, b| {
            b.estimated_values
                .cmp(&a.estimated_values)
                .then_with(|| b.index_ids.len().cmp(&a.index_ids.len()))
                .then_with(|| a.table_name.cmp(&b.table_name))
        });
        Ok(plans)
    }

    fn resolve_data_write_threads(total_tasks: usize, configured_threads: Option<usize>) -> usize {
        const MAX_AUTO_DATA_WRITE_THREADS: usize = 8;

        match configured_threads {
            Some(threads) => threads.max(1).min(total_tasks),
            None => std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
                .min(MAX_AUTO_DATA_WRITE_THREADS)
                .min(total_tasks),
        }
    }

    fn partition_data_table_plans(
        &self,
        plans: Vec<DataTableWritePlan>,
        worker_count: usize,
    ) -> Result<Vec<DataTableWritePlan>> {
        if worker_count == 0 {
            return Err(eyre!("Data write worker count must be positive"));
        }
        let total_values = plans.iter().try_fold(0u128, |total, plan| {
            total
                .checked_add(plan.estimated_values)
                .ok_or_else(|| eyre!("Estimated data write workload overflow"))
        })?;
        const PARTITIONS_PER_WORKER: u128 = 4;
        const MAX_PARTITION_VALUES: u128 = 16_000_000;
        let target_values = total_values
            .div_ceil(worker_count as u128 * PARTITIONS_PER_WORKER)
            .clamp(u128::from(DATA_APPEND_BATCH_VALUES), MAX_PARTITION_VALUES);
        let mut partitions = Vec::new();
        for plan in plans {
            if plan.estimated_values <= target_values || plan.index_ids.len() < 2 {
                partitions.push(plan);
                continue;
            }
            let mut index_ids = Vec::new();
            let mut estimated_values = 0u128;
            for index_id in plan.index_ids {
                let length = u128::from(self.key_index(index_id)?.length);
                if !index_ids.is_empty() && estimated_values + length > target_values {
                    partitions.push(DataTableWritePlan {
                        table_name: plan.table_name.clone(),
                        index_ids: std::mem::take(&mut index_ids),
                        estimated_values,
                    });
                    estimated_values = 0;
                }
                estimated_values += length;
                index_ids.push(index_id);
            }
            partitions.push(DataTableWritePlan {
                table_name: plan.table_name,
                index_ids,
                estimated_values,
            });
        }
        Ok(partitions)
    }

    fn ensure_output_is_not_source(&self, db_path: &std::path::Path) -> Result<()> {
        let Some(output) = utils::FileIdentity::of_path(db_path)? else {
            return Ok(());
        };
        let collision = || {
            eyre!(
                "Output path {:?} refers to the input file. Choose a different output path.",
                db_path
            )
        };
        if self.source_files.contains(&output) {
            return Err(collision());
        }
        // Includes both caller-supplied handles and BINs next to standalone XML.
        for data in self.period_data.values() {
            if let PeriodData::File(file) = data
                && utils::FileIdentity::of_file(file)? == output
            {
                return Err(collision());
            }
        }
        Ok(())
    }

    fn prepare_period_data_for_plans(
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
        let mut compressed = Vec::new();
        for (id, table) in selected {
            let source = self
                .period_data
                .get(&id)
                .ok_or_else(|| eyre!("Missing t_data_{id}.BIN for '{table}'"))?;
            match source {
                PeriodData::File(_) => {},
                PeriodData::ZipEntry(entry) => {
                    Self::report_duckdb_progress(
                        progress,
                        &format!("Verifying stored BIN file {}", entry.name),
                    );
                    entry.verify_checksum()?;
                },
                // Streaming a compressed entry to disk also validates its CRC.
                PeriodData::CompressedZipEntry(entry) => compressed.push((id, entry)),
            }
        }
        if compressed.is_empty() {
            return Ok(None);
        }
        let materialized_dir = tempfile::Builder::new()
            .prefix("plexos2duckdb-bin-")
            .tempdir_in(staging_parent)?;
        let mut files = std::collections::BTreeMap::new();
        let total_periods = compressed.len();

        for (idx, (period_type_id, entry)) in compressed.into_iter().enumerate() {
            Self::report_duckdb_progress(
                progress,
                &format!(
                    "Materializing compressed BIN file {} ({}/{})",
                    entry.name,
                    idx + 1,
                    total_periods
                ),
            );
            let materialized_path = materialized_dir
                .path()
                .join(format!("t_data_{period_type_id}.BIN"));
            entry.materialize_to(&materialized_path)?;
            files.insert(period_type_id, std::fs::File::open(&materialized_path)?);
        }

        Ok(Some(MaterializedPeriodDataFiles::new(
            materialized_dir,
            files,
        )))
    }

    fn planned_data_rows(plans: &[DataTableWritePlan]) -> Result<u64> {
        plans.iter().try_fold(0u64, |total, plan| {
            let rows = u64::try_from(plan.estimated_values)
                .map_err(|_| eyre!("Row count exceeds u64 for table '{}'", plan.table_name))?;
            total
                .checked_add(rows)
                .ok_or_else(|| eyre!("Total data row count exceeds u64"))
        })
    }

    fn write_data_tables(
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

    fn partition_period(&self, plan: &DataTableWritePlan) -> Result<i64> {
        let first = plan
            .index_ids
            .first()
            .ok_or_else(|| eyre!("No key indexes for '{}'", plan.table_name))?;
        Ok(self.key_index(*first)?.period_type_id)
    }

    fn open_period_data(
        &self,
        period: i64,
        prepared: Option<&MaterializedPeriodDataFiles>,
    ) -> Result<PeriodData> {
        // Each partition uses one period. An owned handle lets DuckDB pull rows
        // without storing references to the dataset or reopening paths by name.
        if let Some(file) = prepared.and_then(|files| files.get(period)) {
            return Ok(PeriodData::File(file.try_clone()?));
        }
        match self.period_data.get(&period) {
            Some(PeriodData::File(file)) => Ok(PeriodData::File(file.try_clone()?)),
            Some(PeriodData::ZipEntry(entry)) => Ok(PeriodData::ZipEntry(entry.clone())),
            Some(PeriodData::CompressedZipEntry(_)) => {
                Err(eyre!("t_data_{period}.BIN was not materialized"))
            },
            None => Err(eyre!("Missing t_data_{period}.BIN")),
        }
    }

    fn data_series(&self, index_id: usize, period: i64) -> Result<DataSeries> {
        let ki = self.key_index(index_id)?;
        let key_id = ki.key_id;
        let key = self.key(key_id)?;
        if ki.period_type_id != period {
            return Err(eyre!("Inconsistent period for key_id {key_id}"));
        }
        if ki.position % 8 != 0 {
            return Err(eyre!(
                "BIN position misaligned for key_id {key_id} (pos_bytes={})",
                ki.position
            ));
        }
        // Validate the exclusive byte end and highest block once, before
        // either writer steps through this monotonically increasing range.
        ki.length
            .checked_mul(8)
            .and_then(|bytes| ki.position.checked_add(bytes))
            .ok_or_else(|| eyre!("Byte offset overflow for key_id {key_id}"))?;
        ki.period_offset
            .checked_add(i64::try_from(ki.length)?)
            .ok_or_else(|| eyre!("block_id overflow for key_id {key_id}"))?;
        Ok(DataSeries {
            key_id,
            sample_id: key.sample_id,
            band_id: key.band_id,
            membership_id: key.membership_id,
            position: ki.position,
            value_count: ki.length,
            period_offset: ki.period_offset,
        })
    }

    fn order_parquet_series(&self, index_ids: &mut [usize]) -> Result<()> {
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

    fn write_data_table_to_parquet(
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
        let mut batches = data_batches::Buffer::new(DATA_APPEND_BATCH_VALUES as usize);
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
            .set_max_row_group_row_count(Some(DATA_APPEND_BATCH_VALUES as usize))
            .build();
        Ok(ArrowWriter::try_new(
            file,
            DATA_RECORD_BATCH_SCHEMA.clone(),
            Some(writer_properties),
        )?)
    }

    fn create_external_parquet_data_views(
        &self,
        con: &mut duckdb::Connection,
        parquet_root: &std::path::Path,
        staged_files: &[StagedDataFiles],
        progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        let root = Self::path_string(parquet_root);
        con.execute_batch(&format!(
            "CREATE OR REPLACE MACRO main.plexos2duckdb_external_data_root() AS '{}';",
            Self::sql_string_literal(&root)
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

            let table_ident = Self::quote_ident(&table_name);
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

    fn create_data_table(
        &self,
        con: &mut duckdb::Connection,
        plan: &DataTableWritePlan,
    ) -> Result<()> {
        let vector_size = con.query_row(
            "SELECT current_setting('standard_vector_size')",
            [],
            |row| row.get::<_, u64>(0),
        )?;
        let mut metadata_compression = "USING COMPRESSION rle";
        let mut block_id_compression = "USING COMPRESSION bitpacking";
        for index_id in &plan.index_ids {
            if self.key_index(*index_id)?.length < vector_size {
                metadata_compression = "";
                block_id_compression = "";
                break;
            }
        }
        let table_ident = Self::quote_ident(&plan.table_name);
        con.execute_batch(&format!(
            r#"
            CREATE TABLE data.{table_ident} (
              key_id BIGINT {metadata_compression},
              sample_id BIGINT {metadata_compression},
              band_id BIGINT {metadata_compression},
              membership_id BIGINT {metadata_compression},
              block_id BIGINT {block_id_compression},
              value DOUBLE
            )
        "#
        ))?;
        Ok(())
    }

    fn quote_ident(identifier: &str) -> String {
        format!("\"{}\"", identifier.replace('\"', "\"\""))
    }

    fn sql_string_literal(value: &str) -> String {
        value.replace('\'', "''")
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
                Self::sql_string_literal(&relative_path)
            ));
        }
        Ok(format!("[{}]", sql_values.join(", ")))
    }

    fn resolve_external_data_parquet_dir(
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

    fn path_string(path: &std::path::Path) -> String {
        path.to_string_lossy().replace('\\', "/")
    }

    pub(crate) fn read_exact_at(
        file: &std::fs::File,
        offset: u64,
        buf: &mut [u8],
    ) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt as _;
            return file.read_exact_at(buf, offset);
        }

        #[cfg(windows)]
        {
            use std::os::windows::fs::FileExt as _;

            let mut read_total = 0usize;
            while read_total < buf.len() {
                let n = file.seek_read(&mut buf[read_total..], offset + read_total as u64)?;
                if n == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "failed to fill whole buffer",
                    ));
                }
                read_total += n;
            }

            return Ok(());
        }

        #[cfg(not(any(unix, windows)))]
        {
            use std::io::{Read as _, Seek as _, SeekFrom};

            let mut clone = file.try_clone()?;
            clone.seek(SeekFrom::Start(offset))?;
            clone.read_exact(buf)
        }
    }

    fn collection_name(&self, collection_id: i64) -> Result<String> {
        let collection = self
            .collection
            .get(&collection_id)
            .ok_or(eyre!("Collection not found for {collection_id}"))?;
        let collection_name = collection.name.clone();

        let prefix = if let Some(name) = collection.complement_name.as_deref() {
            name
        } else {
            self.class
                .get(&collection.parent_class_id)
                .ok_or_else(|| eyre!("Parent class not found"))?
                .name
                .as_str()
        };

        Ok(format!("{prefix}_{collection_name}"))
    }

    fn object(&self, object_id: i64) -> Result<&Object> {
        self.object
            .get(&object_id)
            .ok_or_else(|| eyre!("Object not found for {object_id}"))
    }

    fn category(&self, category_id: i64) -> Result<&Category> {
        self.category
            .get(&category_id)
            .ok_or_else(|| eyre!("Category not found for {category_id}"))
    }

    fn membership(&self, membership_id: i64) -> Result<&Membership> {
        self.membership
            .get(&membership_id)
            .ok_or_else(|| eyre!("Membership not found for {membership_id}"))
    }

    fn class(&self, class_id: i64) -> Result<&Class> {
        self.class
            .get(&class_id)
            .ok_or_else(|| eyre!("Class not found for {class_id}"))
    }

    fn collection(&self, collection_id: i64) -> Result<&Collection> {
        self.collection
            .get(&collection_id)
            .ok_or_else(|| eyre!("Collection not found for {collection_id}"))
    }

    fn property(&self, property_id: i64) -> Result<&Property> {
        self.property
            .get(&property_id)
            .ok_or_else(|| eyre!("Property not found for {property_id}"))
    }

    fn unit(&self, unit_id: i64) -> Result<&Unit> {
        self.unit
            .get(&unit_id)
            .ok_or_else(|| eyre!("Unit not found for {unit_id}"))
    }

    fn sample(&self, sample_id: i64) -> Result<&Sample> {
        self.sample
            .get(&sample_id)
            .ok_or_else(|| eyre!("Sample not found for {sample_id}"))
    }

    fn key_index(&self, index_id: usize) -> Result<&KeyIndex> {
        self.key_index
            .get(index_id)
            .ok_or_else(|| eyre!("Key index not found at position {index_id}"))
    }

    fn period_name(&self, period_id: i64) -> &str {
        match period_id {
            0 => "Interval",
            1 => "Day",
            2 => "Week",
            3 => "Month",
            4 => "Year",
            6 => "Hour",
            7 => "Quarter",
            _ => "Unknown",
        }
    }

    fn is_object(&self, collection_id: i64) -> Result<bool> {
        let collection = self.collection(collection_id)?;
        let class = self.class(collection.parent_class_id)?;
        Ok(class.name == "System")
    }

    fn key(&self, key_id: i64) -> Result<&Key> {
        self.key
            .get(&key_id)
            .ok_or_else(|| eyre!("Key with {} not found", key_id))
    }

    pub fn summary_counts(&self) -> impl Iterator<Item = (&'static str, usize)> {
        // Use the same counts for the human-readable and machine-readable outputs.
        [
            ("models", self.model.len()),
            ("objects", self.object.len()),
            ("classes", self.class.len()),
            ("categories", self.category.len()),
            ("attributes", self.attribute.len()),
            ("properties", self.property.len()),
            ("units", self.unit.len()),
            ("bands", self.band.len()),
            ("collections", self.collection.len()),
            ("memberships", self.membership.len()),
            ("keys", self.key.len()),
            ("key_indices", self.key_index.len()),
            ("attribute_data", self.attribute_data.len()),
            ("custom_columns", self.custom_column.len()),
            ("samples", self.sample.len()),
            ("timeslices", self.timeslice.len()),
            ("memo_objects", self.memo_object.len()),
            ("period_data", self.period_data.len()),
            ("config", self.config.len()),
        ]
        .into_iter()
    }

    pub fn print_summary(&self) {
        println!("Summary of PLEXOS solution dataset:");
        println!("  file: {}", self.file.display());
        println!("  model name: {}", self.model_name());
        for (name, count) in self.summary_counts() {
            println!("  {}: {count}", name.replace('_', " "));
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/solution_dataset.rs"]
mod solution_dataset_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hive_partition_labels_round_trip_without_changing_the_path() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let con = duckdb::Connection::open_in_memory()?;
        for label in [
            "Units Generating",
            "CO₂/MWh = 50% + [A]*?",
            r"..\..\value=123",
            "A%2FB",
            "A/B",
            "Trailing. ",
            "__HIVE_DEFAULT_PARTITION__",
        ] {
            let encoded = ExternalParquetLayout::partition_value(label);
            assert!(!encoded.contains(['/', '\\', '=', '[', ']', '*', '?']));
            assert!(!encoded.ends_with(['.', ' ']));
            let dir = temp.path().join(format!("property={encoded}"));
            std::fs::create_dir(&dir)?;
            let file = SolutionDataset::path_string(&dir.join("part-00000.parquet"));
            con.execute("COPY (SELECT 1 AS x) TO ? (FORMAT PARQUET)", [&file])?;
            let decoded: String = con.query_row(
                "SELECT property FROM read_parquet(?, hive_partitioning=true)",
                [&file],
                |row| row.get(0),
            )?;
            assert_eq!(decoded, label);
        }
        Ok(())
    }

    fn partitioned_data_table() -> (SolutionDataset, DataTableWritePlan) {
        let mut dataset = SolutionDataset::default();
        for (key_id, sample_id, membership_id, band_id, length) in [
            (1, 2, 1, 1, 250_000),
            (2, 1, 2, 1, 50_000),
            (3, 1, 1, 2, 50_000),
            (4, 1, 1, 1, 50_000),
        ] {
            dataset.key.insert(
                key_id,
                Key {
                    key_id,
                    sample_id,
                    membership_id,
                    band_id,
                    ..Default::default()
                },
            );
            dataset.key_index.push(KeyIndex {
                key_id,
                length,
                ..Default::default()
            });
        }
        let plan = DataTableWritePlan {
            table_name: "Generation".into(),
            index_ids: vec![0, 1, 2, 3],
            estimated_values: 400_000,
        };
        (dataset, plan)
    }

    #[test]
    fn parquet_parts_follow_sample_order_even_when_larger_parts_run_first() -> Result<()> {
        let (dataset, mut plan) = partitioned_data_table();
        dataset.order_parquet_series(&mut plan.index_ids)?;
        let queue = DataWriteQueue::new(dataset.partition_data_table_plans(vec![plan], 2)?);
        let (part, larger) = queue.next()?.unwrap();
        assert_eq!((part, larger.index_ids), (1, vec![0]));
        let (part, smaller) = queue.next()?.unwrap();
        assert_eq!((part, smaller.index_ids), (0, vec![3, 2, 1]));
        assert!(queue.next()?.is_none());
        Ok(())
    }

    #[test]
    fn data_workers_report_partitioned_table_once() -> Result<()> {
        let (mut dataset, plan) = partitioned_data_table();
        let bin = tempfile::tempfile()?;
        bin.set_len(250_000 * 8)?;
        dataset.period_data.insert(0, PeriodData::File(bin));
        let dir = tempfile::tempdir()?;
        let layout = ExternalParquetLayout {
            root: dir.path().to_owned(),
            table_dirs: [(plan.table_name.clone(), dir.path().to_owned())].into(),
        };

        for target in [None, Some(&layout)] {
            let mut con = duckdb::Connection::open_in_memory()?;
            con.execute_batch("CREATE SCHEMA data;")?;
            if target.is_none() {
                dataset.create_data_table(&mut con, &plan)?;
            }
            let mut events = Vec::new();
            dataset.write_data_tables(
                &mut con,
                vec![plan.clone()],
                Some(2),
                target,
                None,
                &mut Some(&mut |update| {
                    if let DuckdbProgress::Event(event) = update {
                        events.push(event);
                    }
                }),
            )?;
            let mut partitions = 0;
            let mut tables = 0;
            let mut finished = Vec::new();
            assert!(matches!(
                events[0],
                ProgressEvent::DataWriteStart {
                    rows: 400_000,
                    partitions: 2,
                    workers: 2
                }
            ));
            for event in events {
                match event {
                    ProgressEvent::DataWorkerTableEnd { .. } => partitions += 1,
                    ProgressEvent::DataTableStart {
                        index,
                        total,
                        table_name,
                        keys,
                    } => {
                        assert_eq!((index, total, keys, partitions), (1, 1, 4, 2));
                        assert_eq!(table_name, plan.table_name);
                        tables += 1;
                    },
                    ProgressEvent::DataWorkerFinished { completed, .. } => finished.push(completed),
                    _ => {},
                }
            }
            assert_eq!(
                (tables, finished.len(), finished.iter().sum::<usize>()),
                (1, 2, 2)
            );
            let rows: i64 =
                con.query_row("SELECT count(*) FROM data.Generation", [], |r| r.get(0))?;
            assert_eq!(rows, 400_000);
        }
        Ok(())
    }

    #[test]
    fn data_workers_surface_write_error_before_incomplete_table_error() -> Result<()> {
        let (mut dataset, plan) = partitioned_data_table();
        dataset.key_index[0].position = 1;
        let mut con = duckdb::Connection::open_in_memory()?;
        con.execute_batch("CREATE SCHEMA data;")?;
        dataset.create_data_table(&mut con, &plan)?;
        let error = dataset
            .write_data_tables(&mut con, vec![plan], Some(1), None, None, &mut None)
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Data worker 1 failed: BIN position misaligned for key_id 1 (pos_bytes=1)"
        );
        Ok(())
    }
}

#[cfg(test)]
#[path = "../tests/unit/duckdb_writer.rs"]
mod duckdb_writer_tests;
