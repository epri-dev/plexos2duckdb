#![allow(dead_code)]
#![doc = include_str!("../README.md")]

use std::sync::{Arc, LazyLock};

use color_eyre::{Result, eyre::eyre};
use duckdb::arrow::{
    array::{ArrayRef, Float64Array, Int64Array},
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use roxmltree::Node;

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
pub mod utils;
mod xml {
    use std::io::BufRead;

    use color_eyre::{Result, eyre::eyre};
    use quick_xml::{
        Reader,
        events::{BytesStart, Event},
    };

    struct CapturedReader<R> {
        source: R,
        bytes: Vec<u8>,
        consumed: usize,
    }

    impl<R: std::io::Read> CapturedReader<R> {
        fn new(source: R) -> Self {
            Self {
                source,
                bytes: Vec::new(),
                consumed: 0,
            }
        }

        fn consumed_bytes(&self) -> &[u8] {
            &self.bytes[..self.consumed]
        }

        fn take_batch(&mut self, prefix: &[u8], suffix: &[u8]) -> Vec<u8> {
            let mut next = Vec::with_capacity(self.bytes.capacity());
            next.extend_from_slice(prefix);
            next.extend_from_slice(&self.bytes[self.consumed..]);
            let mut batch = std::mem::replace(&mut self.bytes, next);
            batch.truncate(self.consumed);
            batch.extend_from_slice(suffix);
            self.consumed = prefix.len();
            batch
        }
    }

    impl<R: std::io::Read> std::io::Read for CapturedReader<R> {
        fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
            if output.is_empty() {
                return Ok(0);
            }
            let available = self.fill_buf()?;
            let count = output.len().min(available.len());
            output[..count].copy_from_slice(&available[..count]);
            self.consume(count);
            Ok(count)
        }
    }

    impl<R: std::io::Read> BufRead for CapturedReader<R> {
        fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
            if self.consumed == self.bytes.len() {
                let start = self.bytes.len();
                self.bytes.resize(start + 8192, 0);
                match self.source.read(&mut self.bytes[start..]) {
                    Ok(count) => self.bytes.truncate(start + count),
                    Err(error) => {
                        self.bytes.truncate(start);
                        return Err(error);
                    },
                }
            }
            Ok(&self.bytes[self.consumed..])
        }

        fn consume(&mut self, count: usize) {
            assert!(count <= self.bytes.len() - self.consumed);
            self.consumed += count;
        }
    }

    fn is_solution_root(start: &BytesStart<'_>) -> bool {
        start.local_name().as_ref() == "SolutionDataset"
    }

    pub(crate) fn has_solution_root(source: impl BufRead) -> Result<bool> {
        let mut reader = Reader::from_reader(source);
        let mut buffer = Vec::new();
        loop {
            match reader.read_event_into(&mut buffer)? {
                Event::Start(start) | Event::Empty(start) => {
                    return Ok(is_solution_root(&start));
                },
                Event::Eof => return Ok(false),
                _ => {},
            }
            buffer.clear();
        }
    }

    pub(crate) fn read_records(
        source: impl BufRead + Send,
        mut visit: impl FnMut(roxmltree::Node<'_, '_>) -> Result<()>,
    ) -> Result<()> {
        std::thread::scope(|scope| {
            let (sender, receiver) = std::sync::mpsc::sync_channel(2);
            let reader = scope.spawn(move || {
                read_batches(source, |bytes| {
                    sender
                        .send(bytes)
                        .map_err(|_| eyre!("XML record reader stopped"))
                })
            });
            let result = receiver
                .iter()
                .try_for_each(|bytes| visit_batch(&bytes, &mut visit));
            drop(receiver);
            let reader_result = reader
                .join()
                .map_err(|_| eyre!("XML batch reader panicked"))?;
            result?;
            reader_result
        })
    }

    fn read_batches(
        source: impl BufRead,
        mut emit: impl FnMut(Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let mut reader = Reader::from_reader(CapturedReader::new(source));
        reader.config_mut().check_comments = true;
        let mut buffer = Vec::new();
        let mut root_prefix = Vec::new();
        let mut root_end = None;
        let mut depth = 0usize;
        let mut root_seen = false;
        let mut root_closed = false;
        let mut declaration_seen = false;

        loop {
            let event = reader.read_event_into(&mut buffer)?;
            let mut opening_root = false;
            match &event {
                Event::Start(start) | Event::Empty(start) if depth == 0 => {
                    if root_seen {
                        return Err(eyre!("XML contains more than one root element"));
                    }
                    if !is_solution_root(start) {
                        return Err(eyre!(
                            "Expected a SolutionDataset root, found <{}>",
                            start.name().as_ref()
                        ));
                    }
                    root_seen = true;
                    if matches!(event, Event::Empty(_)) {
                        root_closed = true;
                    } else {
                        depth = 1;
                        opening_root = true;
                        root_end = Some(format!("</{}>", start.name().as_ref()).into_bytes());
                    }
                },
                Event::Start(_) => depth += 1,
                Event::End(_) => {
                    depth = depth
                        .checked_sub(1)
                        .ok_or_else(|| eyre!("Unexpected XML closing tag"))?;
                    if depth == 0 {
                        root_closed = true;
                    }
                },
                Event::Text(text) if depth == 0 => {
                    if text
                        .as_ref()
                        .as_bytes()
                        .iter()
                        .any(|byte| !matches!(byte, b' ' | b'\t' | b'\r' | b'\n'))
                    {
                        return Err(eyre!("Text outside the XML root element"));
                    }
                },
                Event::CData(_) if depth == 0 => {
                    return Err(eyre!("CDATA outside the XML root element"));
                },
                Event::Decl(_) => {
                    if root_seen || declaration_seen {
                        return Err(eyre!("Unexpected XML declaration"));
                    }
                    declaration_seen = true;
                },
                Event::DocType(_) => return Err(eyre!("XML DTD is not supported")),
                Event::Eof => {
                    if !root_closed || depth != 0 {
                        return Err(eyre!("Missing or unclosed XML root element"));
                    }
                    return emit(reader.get_mut().take_batch(&[], &[]));
                },
                _ => {},
            }

            if opening_root {
                root_prefix = reader.get_ref().consumed_bytes().to_vec();
            }
            if depth == 1 && reader.get_ref().consumed_bytes().len() >= 262_144 {
                let bytes = reader
                    .get_mut()
                    .take_batch(&root_prefix, root_end.as_ref().expect("root is open"));
                emit(bytes)?;
            }
            buffer.clear();
        }
    }

    fn visit_batch(
        bytes: &[u8],
        visit: &mut impl FnMut(roxmltree::Node<'_, '_>) -> Result<()>,
    ) -> Result<()> {
        let text = std::str::from_utf8(bytes)?;
        let doc = roxmltree::Document::parse(text)?;
        for record in doc
            .root_element()
            .children()
            .filter(roxmltree::Node::is_element)
        {
            visit(record)?;
        }
        Ok(())
    }
}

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
    guid: Option<String>,
}

#[derive(Debug, Default, Clone)]
struct Class {
    class_id: i64,
    name: String,
    state: Option<i64>,
    lang_id: i64,
    class_group_id: i64,
}

#[derive(Debug, Default, Clone)]
struct ClassGroup {
    class_group_id: i64,
    name: String,
    lang_id: i64,
    state: Option<i64>,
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
    period_of_day: i64,
    hour_id: i64,
    day_id: i64,
    week_id: i64,
    month_id: i64,
    quarter_id: Option<i64>,
    fiscal_year_id: i64,
    datetime: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
struct Period1 {
    day_id: i64,
    week_id: i64,
    month_id: i64,
    fiscal_year_id: i64,
    quarter_id: Option<i64>,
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
    enum_id: i64,
    lang_id: i64,
    class_id: i64,
    input_mask: Option<String>,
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

#[derive(Debug)]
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

#[derive(Debug, Clone)]
struct DataRangeWriteTask {
    key_id: i64,
    sample_id: i64,
    band_id: i64,
    membership_id: i64,
    period_type_id: i64,
    position: u64,
    start_value_index: u64,
    value_count: u64,
    period_offset: i64,
}

#[derive(Debug)]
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

#[derive(Debug, Clone, Copy)]
struct DataValueMetadata {
    key_id: i64,
    sample_id: i64,
    band_id: i64,
    membership_id: i64,
    period_offset: i64,
    start_value_index: u64,
}

impl DataValueMetadata {
    fn block_id(&self, chunk_index: usize) -> Result<i64> {
        let chunk_index = u64::try_from(chunk_index).map_err(|_| {
            eyre!(
                "block_id chunk index exceeds u64 for key_id {}",
                self.key_id
            )
        })?;
        let block_idx = self
            .start_value_index
            .checked_add(chunk_index)
            .ok_or_else(|| eyre!("block_id overflow for key_id {}", self.key_id))?;
        i64::try_from(block_idx)
            .map_err(|_| eyre!("block_id exceeds i64 for key_id {}", self.key_id))?
            .checked_add(self.period_offset)
            .and_then(|v| v.checked_add(1))
            .ok_or_else(|| eyre!("block_id overflow for key_id {}", self.key_id))
    }
}

impl StagedDataFiles {
    fn new(table_files: std::collections::BTreeMap<String, Vec<std::path::PathBuf>>) -> Self {
        Self { table_files }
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

impl DataValueMetadata {
    fn record_batch(&self, bytes: &[u8]) -> Result<RecordBatch> {
        if bytes.len() % 8 != 0 {
            return Err(eyre!(
                "Data chunk byte length is not a multiple of f64 width for key_id {}",
                self.key_id
            ));
        }

        let value_count = bytes.len() / 8;
        let mut values = Vec::with_capacity(value_count);
        for chunk in bytes.chunks_exact(8) {
            values.push(f64::from_le_bytes(
                chunk.try_into().expect("chunks_exact gives eight bytes"),
            ));
        }

        let mut block_ids = Vec::with_capacity(value_count);
        for idx in 0..value_count {
            block_ids.push(self.block_id(idx)?);
        }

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

#[derive(Debug)]
enum DataWriteWorkerEvent {
    TableStarted {
        worker_id: usize,
        index: usize,
        table_name: String,
        keys: usize,
        rows: u64,
    },
    TableProgress {
        worker_id: usize,
        index: usize,
        rows: u64,
    },
    TableCompleted {
        worker_id: usize,
        index: usize,
        table_name: String,
        keys: usize,
        rows: u64,
    },
    Finished {
        worker_id: usize,
        completed: usize,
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

    /// Get a unit by its ID
    fn get_unit(&self, id: i64) -> Option<&Unit> {
        self.unit.get(&id)
    }

    /// Get a category by its ID
    fn get_category(&self, id: i64) -> Option<&Category> {
        self.category.get(&id)
    }

    /// Get all categories of a specific class
    fn get_categories_by_class(&self, class_id: i64) -> Vec<&Category> {
        self.category
            .values()
            .filter(|c| c.class_id == class_id)
            .collect()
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
        if let Some(name) = names.next() {
            if names.all(|other| other == name) {
                return name;
            }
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

    fn with_xml_reader_impl(
        mut self,
        reader: impl std::io::BufRead + Send,
        mut report: Option<&mut dyn FnMut(&str)>,
    ) -> Result<Self> {
        Self::report_progress(&mut report, "Parsing XML document");
        self.initialize_xml_record_maps();

        let mut last_tag = None;
        xml::read_records(reader, |record_node| {
            let tag = record_node.tag_name().name();
            if last_tag.as_deref() != Some(tag) {
                if let Some(label) = xml_record_progress_label(tag) {
                    Self::report_progress(&mut report, label);
                }
                last_tag = Some(tag.to_owned());
            }
            self.parse_xml_record(tag, &record_node)
        })?;

        Self::report_progress(&mut report, "Sorting XML records");
        self.sort_xml_records();

        Self::report_progress(&mut report, "Updating property band ids");
        self.update_property_band_id()?;
        Self::report_progress(&mut report, "Building timestamp blocks");
        self.update_timestamp_block()?;
        Self::report_progress(&mut report, "Updating collection membership counts");
        self.update_collection_membership_count()?;
        Self::report_progress(&mut report, "Grouping data tables");
        self.update_data_tables()?;

        Ok(self)
    }

    fn initialize_xml_record_maps(&mut self) {
        for name in [
            "interval", "day", "week", "month", "year", "hour", "quarter",
        ] {
            self.period.entry(name.to_string()).or_default();
        }
    }

    fn parse_xml_record(&mut self, tag: &str, record_node: &Node) -> Result<()> {
        match tag {
            "t_attribute_data" => self.parse_attribute_data(record_node),
            "t_attribute" => self.parse_attribute(record_node),
            "t_property" => self.parse_property(record_node),
            "t_band" => self.parse_band(record_node),
            "t_category" => self.parse_category(record_node),
            "t_class_group" => self.parse_class_group(record_node),
            "t_class" => self.parse_class(record_node),
            "t_collection" => self.parse_collection(record_node),
            "t_config" => self.parse_config(record_node),
            "t_key_index" => self.parse_key_index(record_node),
            "t_key" => self.parse_key(record_node),
            "t_membership" => self.parse_membership(record_node),
            "t_model" => self.parse_model(record_node),
            "t_object" => self.parse_object(record_node),
            "t_period_0" => self.parse_period0(record_node),
            "t_period_1" => self.parse_period1(record_node),
            "t_period_2" => self.parse_period2(record_node),
            "t_period_3" => self.parse_period3(record_node),
            "t_period_4" => self.parse_period4(record_node),
            "t_period_6" => self.parse_period6(record_node),
            "t_period_7" => self.parse_period7(record_node),
            "t_phase_1" => self.parse_phase(Phase::LT, record_node),
            "t_phase_2" => self.parse_phase(Phase::PASA, record_node),
            "t_phase_3" => self.parse_phase(Phase::MT, record_node),
            "t_phase_4" => self.parse_phase(Phase::ST, record_node),
            "t_sample" => self.parse_sample(record_node),
            "t_sample_weight" => self.parse_sample_weight(record_node),
            "t_timeslice" => self.parse_timeslice(record_node),
            "t_unit" => self.parse_unit(record_node),
            "t_memo_object" => self.parse_memo_object(record_node),
            "t_custom_column" => self.parse_custom_column(record_node),
            _ => Ok(()),
        }
    }

    fn sort_xml_records(&mut self) {
        self.attribute_data
            .sort_by_key(|data| (data.object_id, data.attribute_id));
        sort_index_map_if_needed(&mut self.attribute);
        sort_index_map_if_needed(&mut self.band);
        sort_index_map_if_needed(&mut self.category);
        sort_index_map_if_needed(&mut self.class_group);
        sort_index_map_if_needed(&mut self.class);
        sort_index_map_if_needed(&mut self.collection);
        sort_index_map_if_needed(&mut self.membership);
        sort_index_map_if_needed(&mut self.config);
        self.key_index
            .sort_by_key(|index| (index.key_id, index.period_type_id));
        sort_index_map_if_needed(&mut self.key);
        sort_index_map_if_needed(&mut self.model);
        sort_index_map_if_needed(&mut self.object);
        sort_index_map_if_needed(&mut self.property);
        sort_index_map_if_needed(&mut self.sample);
        self.sample_weight
            .sort_by_key(|weight| (weight.sample_id, weight.phase_id));
        sort_index_map_if_needed(&mut self.timeslice);
        sort_index_map_if_needed(&mut self.unit);
        sort_index_map_if_needed(&mut self.custom_column);

        for records in self.period.values_mut() {
            sort_index_map_if_needed(records);
        }
        for records in self.phase.values_mut() {
            sort_index_map_if_needed(records);
        }
    }

    fn parse_model(&mut self, model_node: &Node) -> Result<()> {
        let model_id = get_child(model_node, "model_id")?;
        let name = get_child(model_node, "name")?;

        let model = Model { model_id, name };
        self.model.insert(model.model_id, model);
        Ok(())
    }

    fn parse_object(&mut self, object_node: &Node) -> Result<()> {
        let class_id = get_child(object_node, "class_id")?;
        let name = get_child(object_node, "name")?;
        let category_id = get_child(object_node, "category_id")?;
        let index = get_child(object_node, "index")?;
        let object_id = get_child(object_node, "object_id")?;
        let show = get_child(object_node, "show")?;
        let guid = get_child(object_node, "GUID").ok();

        let object = Object {
            class_id,
            name,
            category_id,
            index,
            object_id,
            show,
            guid,
        };
        self.object.insert(object.object_id, object);
        Ok(())
    }

    fn parse_membership(&mut self, membership_node: &Node) -> Result<()> {
        let membership_id = get_child(membership_node, "membership_id")?;
        let parent_class_id = get_child(membership_node, "parent_class_id")?;
        let child_class_id = get_child(membership_node, "child_class_id")?;
        let collection_id = get_child(membership_node, "collection_id")?;
        let parent_object_id = get_child(membership_node, "parent_object_id")?;
        let child_object_id = get_child(membership_node, "child_object_id")?;

        let membership = Membership {
            membership_id,
            parent_class_id,
            child_class_id,
            collection_id,
            parent_object_id,
            child_object_id,
            collection_idx: 0,
        };
        self.membership.insert(membership.membership_id, membership);
        Ok(())
    }

    fn parse_attribute(&mut self, attribute_node: &Node) -> Result<()> {
        let attribute_id = get_child(attribute_node, "attribute_id")?;
        let class_id = get_child(attribute_node, "class_id")?;
        let enum_id = get_child(attribute_node, "enum_id")?;
        let name = get_child(attribute_node, "name")?;
        let description = get_child(attribute_node, "description")?;
        let input_mask = get_child(attribute_node, "input_mask").ok();
        let lang_id = get_child(attribute_node, "lang_id")?;

        let attribute = Attribute {
            attribute_id,
            class_id,
            enum_id,
            name,
            description,
            lang_id,
            input_mask,
        };
        self.attribute.insert(attribute.attribute_id, attribute);
        Ok(())
    }

    fn parse_property(&mut self, property_node: &Node) -> Result<()> {
        let property_id = get_child(property_node, "property_id")?;
        let name = get_child(property_node, "name")?;
        let summary_name = get_child(property_node, "summary_name")?;
        let enum_id = get_child(property_node, "enum_id")?;
        let unit_id = get_child(property_node, "unit_id")?;
        let summary_unit_id = get_child(property_node, "summary_unit_id")?;
        let is_multi_band = get_child(property_node, "is_multi_band")?;
        let is_period = get_child(property_node, "is_period")?;
        let is_summary = get_child(property_node, "is_summary")?;
        let collection_id = get_child(property_node, "collection_id")?;
        let lang_id = get_child(property_node, "lang_id")?;

        let property = Property {
            property_id,
            name,
            summary_name,
            lang_id,
            enum_id,
            unit_id,
            summary_unit_id,
            is_multi_band,
            is_period,
            is_summary,
            collection_id,
            band_id: 0,
        };
        self.property.insert(property.property_id, property);
        Ok(())
    }

    fn parse_config(&mut self, config_node: &Node) -> Result<()> {
        let element = get_child(config_node, "element")?;
        let value = get_child(config_node, "value").ok();

        self.config.insert(element, value);
        Ok(())
    }

    fn parse_unit(&mut self, unit_node: &Node) -> Result<()> {
        let unit_id = get_child(unit_node, "unit_id")?;
        let value = get_child(unit_node, "value")?;
        let lang_id = get_child(unit_node, "lang_id")?;

        let unit = Unit {
            id: unit_id,
            value,
            lang_id,
        };
        self.unit.insert(unit.id, unit);
        Ok(())
    }

    fn parse_band(&mut self, band_node: &Node) -> Result<()> {
        let band_id = get_child(band_node, "band_id")?;
        self.band.insert(band_id, band_id);
        Ok(())
    }

    fn parse_category(&mut self, category_node: &Node) -> Result<()> {
        let category_id = get_child(category_node, "category_id")?;
        let class_id = get_child(category_node, "class_id")?;
        let rank = get_child(category_node, "rank")?;
        let name = get_child(category_node, "name")?;

        let category = Category {
            category_id,
            class_id,
            rank,
            name,
        };
        self.category.insert(category.category_id, category);
        Ok(())
    }

    fn parse_class(&mut self, class_node: &Node) -> Result<()> {
        let class_id = get_child(class_node, "class_id")?;
        let name = get_child(class_node, "name")?;
        let class_group_id = get_child(class_node, "class_group_id")?;
        let lang_id = get_child(class_node, "lang_id")?;
        let state = get_child(class_node, "state").ok();

        let class = Class {
            class_id,
            name,
            class_group_id,
            lang_id,
            state,
        };
        self.class.insert(class.class_id, class);
        Ok(())
    }

    fn parse_class_group(&mut self, class_group_node: &Node) -> Result<()> {
        let class_group_id = get_child(class_group_node, "class_group_id")?;
        let name = get_child(class_group_node, "name")?;
        let lang_id = get_child(class_group_node, "lang_id")?;
        let state = get_child(class_group_node, "state").ok();

        let class_group = ClassGroup {
            class_group_id,
            name,
            lang_id,
            state,
        };
        self.class_group
            .insert(class_group.class_group_id, class_group);
        Ok(())
    }

    fn parse_collection(&mut self, collection_node: &Node) -> Result<()> {
        let collection_id = get_child(collection_node, "collection_id")?;
        let parent_class_id = get_child(collection_node, "parent_class_id")?;
        let child_class_id = get_child(collection_node, "child_class_id")?;
        let name = get_child(collection_node, "name")?;
        let complement_name = get_child(collection_node, "complement_name").ok();
        let lang_id = get_child(collection_node, "lang_id")?;

        let collection = Collection {
            collection_id,
            parent_class_id,
            child_class_id,
            name,
            complement_name,
            lang_id,
            n_members: 0,
        };
        self.collection.insert(collection.collection_id, collection);
        Ok(())
    }

    fn parse_key(&mut self, key_node: &Node) -> Result<()> {
        let mut key_id: Option<i64> = None;
        let mut membership_id: Option<i64> = None;
        let mut model_id: Option<i64> = None;
        let mut phase_id: Option<i64> = None;
        let mut property_id: Option<i64> = None;
        let mut period_type_id: Option<i64> = None;
        let mut band_id: Option<i64> = None;
        let mut sample_id: Option<i64> = None;
        let mut timeslice_id: Option<i64> = None;

        for child in key_node.children().filter(Node::is_element) {
            match child.tag_name().name() {
                "key_id" if key_id.is_none() => key_id = Some(parse_element_text(&child)?),
                "membership_id" if membership_id.is_none() => {
                    membership_id = Some(parse_element_text(&child)?)
                },
                "model_id" if model_id.is_none() => model_id = Some(parse_element_text(&child)?),
                "phase_id" if phase_id.is_none() => phase_id = Some(parse_element_text(&child)?),
                "property_id" if property_id.is_none() => {
                    property_id = Some(parse_element_text(&child)?)
                },
                "period_type_id" if period_type_id.is_none() => {
                    period_type_id = Some(parse_element_text(&child)?)
                },
                "band_id" if band_id.is_none() => band_id = Some(parse_element_text(&child)?),
                "sample_id" if sample_id.is_none() => sample_id = Some(parse_element_text(&child)?),
                "timeslice_id" if timeslice_id.is_none() => {
                    timeslice_id = Some(parse_element_text(&child)?)
                },
                _ => {},
            }
        }

        let period_type_id = required_xml_field(period_type_id, "period_type_id", key_node)?;
        let key = Key {
            key_id: required_xml_field(key_id, "key_id", key_node)?,
            membership_id: required_xml_field(membership_id, "membership_id", key_node)?,
            model_id: required_xml_field(model_id, "model_id", key_node)?,
            phase_id: required_xml_field(phase_id, "phase_id", key_node)?,
            property_id: required_xml_field(property_id, "property_id", key_node)?,
            is_summary: period_type_id == 1,
            band_id: required_xml_field(band_id, "band_id", key_node)?,
            sample_id: required_xml_field(sample_id, "sample_id", key_node)?,
            timeslice_id: required_xml_field(timeslice_id, "timeslice_id", key_node)?,
        };
        self.key.insert(key.key_id, key);
        Ok(())
    }

    fn parse_key_index(&mut self, key_index_node: &Node) -> Result<()> {
        let mut key_id: Option<i64> = None;
        let mut period_type_id: Option<i64> = None;
        let mut position: Option<u64> = None;
        let mut length: Option<u64> = None;
        let mut period_offset: Option<i64> = None;

        for child in key_index_node.children().filter(Node::is_element) {
            match child.tag_name().name() {
                "key_id" if key_id.is_none() => key_id = Some(parse_element_text(&child)?),
                "period_type_id" if period_type_id.is_none() => {
                    period_type_id = Some(parse_element_text(&child)?)
                },
                "position" if position.is_none() => position = Some(parse_element_text(&child)?),
                "length" if length.is_none() => length = Some(parse_element_text(&child)?),
                "period_offset" if period_offset.is_none() => {
                    period_offset = Some(parse_element_text(&child)?)
                },
                _ => {},
            }
        }

        let key_index = KeyIndex {
            key_id: required_xml_field(key_id, "key_id", key_index_node)?,
            period_type_id: required_xml_field(period_type_id, "period_type_id", key_index_node)?,
            position: required_xml_field(position, "position", key_index_node)?,
            length: required_xml_field(length, "length", key_index_node)?,
            period_offset: required_xml_field(period_offset, "period_offset", key_index_node)?,
        };
        self.key_index.push(key_index);
        Ok(())
    }

    fn parse_period0(&mut self, period_node: &Node) -> Result<()> {
        let interval_id = get_child(period_node, "interval_id")?;
        let hour_id = get_child(period_node, "hour_id")?;
        let day_id = get_child(period_node, "day_id")?;
        let week_id = get_child(period_node, "week_id")?;
        let month_id = get_child(period_node, "month_id")?;
        let fiscal_year_id = get_child(period_node, "fiscal_year_id")?;
        let datetime = get_period_datetime(period_node, "datetime")?;
        let period_of_day = get_child(period_node, "period_of_day")?;
        let quarter_id = get_child(period_node, "quarter_id").ok();

        let period = Period0 {
            interval_id,
            hour_id,
            day_id,
            week_id,
            month_id,
            fiscal_year_id,
            datetime,
            period_of_day,
            quarter_id,
        };
        self.period
            .get_mut("interval")
            .expect("interval records initialized")
            .insert(period.interval_id, PeriodType::Interval(period));
        Ok(())
    }

    fn parse_period1(&mut self, period_node: &Node) -> Result<()> {
        let day_id = get_child(period_node, "day_id")?;
        let date = get_period_datetime(period_node, "date")?;
        let week_id = get_child(period_node, "week_id")?;
        let month_id = get_child(period_node, "month_id")?;
        let fiscal_year_id = get_child(period_node, "fiscal_year_id")?;
        let quarter_id = get_child(period_node, "quarter_id").ok();
        let period = Period1 {
            day_id,
            date,
            week_id,
            month_id,
            fiscal_year_id,
            quarter_id,
        };

        self.period
            .get_mut("day")
            .expect("day records initialized")
            .insert(period.day_id, PeriodType::Day(period));
        Ok(())
    }

    fn parse_period2(&mut self, period_node: &Node) -> Result<()> {
        let week_id = get_child(period_node, "week_id")?;
        let week_ending = get_period_datetime(period_node, "week_ending")?;
        let period = Period2 {
            week_id,
            week_ending,
        };
        self.period
            .get_mut("week")
            .expect("week records initialized")
            .insert(period.week_id, PeriodType::Week(period));
        Ok(())
    }

    fn parse_period3(&mut self, period_node: &Node) -> Result<()> {
        let month_id = get_child(period_node, "month_id")?;
        let month_beginning = get_period_datetime(period_node, "month_beginning")?;
        let period = Period3 {
            month_id,
            month_beginning,
        };
        self.period
            .get_mut("month")
            .expect("month records initialized")
            .insert(period.month_id, PeriodType::Month(period));
        Ok(())
    }

    fn parse_period4(&mut self, period_node: &Node) -> Result<()> {
        let fiscal_year_id = get_child(period_node, "fiscal_year_id")?;
        let year_ending = get_period_datetime(period_node, "year_ending")?;
        let period = Period4 {
            fiscal_year_id,
            year_ending,
        };
        self.period
            .get_mut("year")
            .expect("year records initialized")
            .insert(period.fiscal_year_id, PeriodType::Year(period));
        Ok(())
    }

    fn parse_period6(&mut self, period_node: &Node) -> Result<()> {
        let hour_id = get_child(period_node, "hour_id")?;
        let datetime = get_period_datetime(period_node, "datetime")?;
        let period = Period6 { hour_id, datetime };
        self.period
            .get_mut("hour")
            .expect("hour records initialized")
            .insert(period.hour_id, PeriodType::Hour(period));
        Ok(())
    }

    fn parse_period7(&mut self, period_node: &Node) -> Result<()> {
        let quarter_id = get_child(period_node, "quarter_id")?;
        let quarter_beginning = get_period_datetime(period_node, "quarter_beginning")?;
        let period = Period7 {
            quarter_id,
            quarter_beginning,
        };
        self.period
            .get_mut("quarter")
            .expect("quarter records initialized")
            .insert(period.quarter_id, PeriodType::Quarter(period));
        Ok(())
    }

    fn parse_phase(&mut self, phase: Phase, phase_node: &Node) -> Result<()> {
        let interval_id = get_child(phase_node, "interval_id")?;
        let period_id = get_child(phase_node, "period_id")?;
        self.phase
            .entry(phase)
            .or_default()
            .insert(interval_id, period_id);
        Ok(())
    }

    fn parse_sample(&mut self, sample_node: &Node) -> Result<()> {
        let id = get_child(sample_node, "sample_id")?;
        let name = get_child(sample_node, "sample_name").ok();

        let sample = Sample {
            sample_id: id,
            name,
        };
        self.sample.insert(sample.sample_id, sample);
        Ok(())
    }

    fn parse_sample_weight(&mut self, sample_weight_node: &Node) -> Result<()> {
        let sample_id = get_child(sample_weight_node, "sample_id")?;
        let phase_id = get_child(sample_weight_node, "phase_id")?;
        let weight = get_child(sample_weight_node, "value")?;

        let sample_weight = SampleWeight {
            sample_id,
            phase_id,
            weight,
        };
        self.sample_weight.push(sample_weight);
        Ok(())
    }

    fn parse_timeslice(&mut self, timeslice_node: &Node) -> Result<()> {
        let timeslice_id = get_child(timeslice_node, "timeslice_id")?;
        let name = get_child(timeslice_node, "name")?;

        let timeslice = Timeslice { timeslice_id, name };
        self.timeslice.insert(timeslice.timeslice_id, timeslice);
        Ok(())
    }

    fn parse_attribute_data(&mut self, attribute_node: &Node) -> Result<()> {
        let object_id = attribute_node
            .children()
            .find(|node| node.is_element() && node.tag_name().name() == "object_id")
            .filter(|node| node.text().is_some())
            .map(|node| parse_element_text(&node))
            .transpose()?;
        let attribute_id = get_child(attribute_node, "attribute_id")?;
        let value = get_child(attribute_node, "value")?;

        let attribute_data = AttributeData {
            object_id,
            attribute_id,
            value,
        };
        self.attribute_data.push(attribute_data);
        Ok(())
    }

    fn parse_memo_object(&mut self, memo_node: &Node) -> Result<()> {
        let value = get_child(memo_node, "value")?;
        let column_id = get_child(memo_node, "column_id")?;
        let object_id = get_child(memo_node, "object_id")?;

        let memo_object = MemoObject {
            value,
            column_id,
            object_id,
        };
        self.memo_object.push(memo_object);
        Ok(())
    }

    fn parse_custom_column(&mut self, custom_column_node: &Node) -> Result<()> {
        let column_id = get_child(custom_column_node, "column_id")?;
        let name = get_child(custom_column_node, "name")?;
        let position = get_child(custom_column_node, "position")?;
        let class_id = get_child(custom_column_node, "class_id")?;
        let custom_column = CustomColumn {
            column_id,
            name,
            position,
            class_id,
        };
        self.custom_column
            .insert(custom_column.column_id, custom_column);
        Ok(())
    }

    fn update_property_band_id(&mut self) -> Result<()> {
        for (_, key) in self.key.iter() {
            let property_id = key.property_id;
            let band_id = key.band_id;
            if let Some(p) = self.property.get_mut(&property_id) {
                p.band_id = (p.band_id).max(band_id);
            }
        }
        Ok(())
    }

    fn update_timestamp_block(&mut self) -> Result<()> {
        // Non-interval data is indexed by its own period ID (day_id, month_id, ...) in every
        // phase, so these blocks must not depend on which intervals a phase covers.
        let mut period_rows =
            std::collections::BTreeMap::<String, Vec<(i64, chrono::DateTime<chrono::Utc>)>>::new();
        for records in self.period.values() {
            for (&period_id, period) in records {
                if !matches!(period, PeriodType::Interval(_)) {
                    period_rows
                        .entry(period.name())
                        .or_default()
                        .push((period_id, period.datetime()));
                }
            }
        }

        let intervals = self
            .period
            .get("interval")
            .expect("interval records initialized");
        let mut timestamp_block = std::collections::BTreeMap::new();
        for (phase, interval_periods) in &self.phase {
            // Interval data is indexed by phase period, and one period can span many intervals.
            let interval_rows = interval_periods
                .iter()
                .filter_map(|(interval_id, &period_id)| {
                    let interval = intervals.get(interval_id)?;
                    Some((period_id, interval.datetime()))
                })
                .collect::<Vec<_>>();
            if !interval_rows.is_empty() {
                timestamp_block.insert(format!("{}__Interval", phase.name()), interval_rows);
            }
            for (period_name, rows) in &period_rows {
                timestamp_block.insert(format!("{}__{period_name}", phase.name()), rows.clone());
            }
        }
        self.timestamp_block = timestamp_block;
        Ok(())
    }

    fn update_collection_membership_count(&mut self) -> Result<()> {
        // count how many memberships per collection
        let mut membership_counts: std::collections::HashMap<i64, usize> =
            std::collections::HashMap::new();

        for membership in self.membership.values() {
            *membership_counts
                .entry(membership.collection_id)
                .or_insert(0) += 1;
        }

        // assign 0-based index per membership and update collection's n_members
        let mut collection_indices: std::collections::HashMap<i64, usize> =
            std::collections::HashMap::new();

        for membership in self.membership.values_mut() {
            let collection_id = membership.collection_id;

            let idx = collection_indices.entry(collection_id).or_insert(0);
            membership.collection_idx = *idx;
            *idx += 1;

            if let Some(collection) = self.collection.get_mut(&collection_id) {
                collection.n_members = *membership_counts.get(&collection_id).unwrap_or(&0);
            }
        }

        Ok(())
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

        if let Some(external_data_parquet_dir) = external_data_parquet_dir {
            let parent =
                Self::resolve_external_data_parquet_dir(db_path, external_data_parquet_dir)?;
            std::fs::create_dir_all(&parent)?;
            // Each staged database gets its own files, even when the parent directory is shared.
            let run_dir = tempfile::Builder::new()
                .prefix("plexos2duckdb-data-")
                .tempdir_in(parent)?;
            let layout = ExternalParquetLayout::new(run_dir.path(), data_tables)?;
            self.populate_table_data_external_parquet(
                con,
                plans,
                data_write_threads,
                &layout,
                materialized_period_data.as_ref(),
                progress,
            )?;
            Ok(Some(run_dir))
        } else {
            self.populate_table_data_direct(
                con,
                plans,
                data_write_threads,
                materialized_period_data.as_ref(),
                progress,
            )?;
            Ok(None)
        }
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

    fn populate_table_data_direct(
        &self,
        con: &duckdb::Connection,
        plans: Vec<DataTableWritePlan>,
        configured_threads: Option<usize>,
        materialized_period_data: Option<&MaterializedPeriodDataFiles>,
        progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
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
        Self::report_duckdb_progress(
            progress,
            &format!(
                "Writing BIN tables directly to DuckDB with {worker_count} workers ({} partitions)",
                plans.len()
            ),
        );
        con.execute_batch(
            "SET preserve_insertion_order = false;
             SET threads = 1;",
        )?;
        let worker_connections = (0..worker_count)
            .map(|_| con.try_clone())
            .collect::<duckdb::Result<Vec<_>>>()?;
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
            for (worker_idx, worker_con) in worker_connections.into_iter().enumerate() {
                let worker_tx = tx.clone();
                let queue = &queue;
                handles.push(scope.spawn(move || -> Result<()> {
                    let result = self.write_data_table_plans_to_duckdb(
                        worker_idx,
                        queue,
                        &worker_con,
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

            let mut completed_tables = 0usize;
            for event in rx {
                match event {
                    DataWriteWorkerEvent::TableStarted {
                        worker_id,
                        index,
                        table_name,
                        keys,
                        rows,
                    } => {
                        if let Some(report) = progress.as_mut() {
                            report(DuckdbProgress::Event(ProgressEvent::DataWorkerTableStart {
                                worker_id,
                                index,
                                table_name,
                                keys,
                                rows,
                            }));
                        }
                    },
                    DataWriteWorkerEvent::TableProgress {
                        worker_id,
                        index,
                        rows,
                    } => {
                        if let Some(report) = progress.as_mut() {
                            report(DuckdbProgress::Event(
                                ProgressEvent::DataWorkerTableProgress {
                                    worker_id,
                                    index,
                                    rows,
                                },
                            ));
                        }
                    },
                    DataWriteWorkerEvent::TableCompleted {
                        worker_id,
                        index,
                        table_name,
                        keys,
                        rows,
                    } => {
                        if let Some(report) = progress.as_mut() {
                            report(DuckdbProgress::Event(ProgressEvent::DataWorkerTableEnd {
                                worker_id,
                                index,
                                rows,
                            }));
                        }

                        let (remaining_parts, completed_keys) = table_progress
                            .get_mut(&table_name)
                            .ok_or_else(|| eyre!("Unexpected completed table: {table_name}"))?;
                        *remaining_parts = remaining_parts.checked_sub(1).ok_or_else(|| {
                            eyre!("Too many completed partitions for table: {table_name}")
                        })?;
                        *completed_keys += keys;
                        if *remaining_parts != 0 {
                            continue;
                        }
                        let keys = *completed_keys;
                        completed_tables += 1;
                        if let Some(report) = progress.as_mut() {
                            report(DuckdbProgress::Event(ProgressEvent::DataTableStart {
                                index: completed_tables,
                                total: total_tables,
                                table_name,
                                keys,
                            }));
                            report(DuckdbProgress::Event(ProgressEvent::DataTableEnd));
                        }
                    },
                    DataWriteWorkerEvent::Finished {
                        worker_id,
                        completed,
                    } => {
                        if let Some(report) = progress.as_mut() {
                            report(DuckdbProgress::Event(ProgressEvent::DataWorkerFinished {
                                worker_id,
                                completed,
                            }));
                        }
                    },
                }
            }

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
        })
    }

    fn write_data_table_plans_to_duckdb(
        &self,
        worker_idx: usize,
        queue: &DataWriteQueue,
        con: &duckdb::Connection,
        materialized_period_data: Option<&MaterializedPeriodDataFiles>,
        worker_tx: &std::sync::mpsc::Sender<DataWriteWorkerEvent>,
    ) -> Result<()> {
        let mut completed = 0;
        while let Some((_, table_plan)) = queue.next()? {
            let worker_table_index = completed + 1;
            let table_name = table_plan.table_name.clone();
            let keys = table_plan.index_ids.len();
            let rows = u64::try_from(table_plan.estimated_values)?;
            worker_tx
                .send(DataWriteWorkerEvent::TableStarted {
                    worker_id: worker_idx,
                    index: worker_table_index,
                    table_name: table_name.clone(),
                    keys,
                    rows,
                })
                .map_err(|_| eyre!("Data write progress receiver stopped"))?;

            con.execute_batch("BEGIN TRANSACTION;")?;
            let mut appender = con.appender_to_db(&table_name, "data")?;
            self.write_data_table_to_appender(
                &mut appender,
                &table_plan,
                materialized_period_data,
                |rows| {
                    worker_tx
                        .send(DataWriteWorkerEvent::TableProgress {
                            worker_id: worker_idx,
                            index: worker_table_index,
                            rows,
                        })
                        .map_err(|_| eyre!("Data write progress receiver stopped"))
                },
            )?;
            appender.flush()?;
            drop(appender);
            con.execute_batch("COMMIT;")?;
            completed = worker_table_index;

            worker_tx
                .send(DataWriteWorkerEvent::TableCompleted {
                    worker_id: worker_idx,
                    index: worker_table_index,
                    table_name,
                    keys,
                    rows,
                })
                .map_err(|_| eyre!("Data write progress receiver stopped"))?;
        }
        worker_tx
            .send(DataWriteWorkerEvent::Finished {
                worker_id: worker_idx,
                completed,
            })
            .map_err(|_| eyre!("Data write progress receiver stopped"))?;
        Ok(())
    }

    fn write_data_table_to_appender(
        &self,
        appender: &mut duckdb::Appender<'_>,
        plan: &DataTableWritePlan,
        materialized_period_data: Option<&MaterializedPeriodDataFiles>,
        report_rows: impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        self.write_data_table_batches(
            plan,
            materialized_period_data,
            |record_batch| {
                appender.append_record_batch(record_batch)?;
                Ok(())
            },
            report_rows,
        )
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

    fn populate_table_data_external_parquet(
        &self,
        con: &mut duckdb::Connection,
        mut plans: Vec<DataTableWritePlan>,
        configured_threads: Option<usize>,
        layout: &ExternalParquetLayout,
        materialized_period_data: Option<&MaterializedPeriodDataFiles>,
        progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        for plan in &mut plans {
            self.order_parquet_series(&mut plan.index_ids)?;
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
        Self::report_duckdb_progress(
            progress,
            &format!(
                "Writing external parquet tables with {worker_count} workers ({} partitions)",
                plans.len()
            ),
        );
        if let Some(report) = progress.as_mut() {
            report(DuckdbProgress::Event(ProgressEvent::DataWriteStart {
                rows: total_rows,
                partitions: plans.len(),
                workers: worker_count,
            }));
        }

        let queue = DataWriteQueue::new(plans);
        let (tx, rx) = std::sync::mpsc::channel::<DataWriteWorkerEvent>();
        let staged_files = std::thread::scope(|scope| -> Result<Vec<StagedDataFiles>> {
            let mut handles = Vec::with_capacity(worker_count);
            for worker_idx in 0..worker_count {
                let worker_tx = tx.clone();
                let queue = &queue;
                handles.push(scope.spawn(move || -> Result<StagedDataFiles> {
                    let result = self.write_data_table_plans_to_parquet_files(
                        worker_idx,
                        queue,
                        layout,
                        materialized_period_data,
                        &worker_tx,
                    );
                    if result.is_err() {
                        queue.cancel();
                    }
                    result.map(StagedDataFiles::new)
                }));
            }
            drop(tx);

            let mut completed_tables = 0usize;
            for event in rx {
                match event {
                    DataWriteWorkerEvent::TableStarted {
                        worker_id,
                        index,
                        table_name,
                        keys,
                        rows,
                    } => {
                        if let Some(report) = progress.as_mut() {
                            report(DuckdbProgress::Event(ProgressEvent::DataWorkerTableStart {
                                worker_id,
                                index,
                                table_name,
                                keys,
                                rows,
                            }));
                        }
                    },
                    DataWriteWorkerEvent::TableProgress {
                        worker_id,
                        index,
                        rows,
                    } => {
                        if let Some(report) = progress.as_mut() {
                            report(DuckdbProgress::Event(
                                ProgressEvent::DataWorkerTableProgress {
                                    worker_id,
                                    index,
                                    rows,
                                },
                            ));
                        }
                    },
                    DataWriteWorkerEvent::TableCompleted {
                        worker_id,
                        index,
                        table_name,
                        keys,
                        rows,
                    } => {
                        if let Some(report) = progress.as_mut() {
                            report(DuckdbProgress::Event(ProgressEvent::DataWorkerTableEnd {
                                worker_id,
                                index,
                                rows,
                            }));
                        }

                        let (remaining_parts, completed_keys) = table_progress
                            .get_mut(&table_name)
                            .ok_or_else(|| eyre!("Unexpected completed table: {table_name}"))?;
                        *remaining_parts = remaining_parts.checked_sub(1).ok_or_else(|| {
                            eyre!("Too many completed partitions for table: {table_name}")
                        })?;
                        *completed_keys += keys;
                        if *remaining_parts != 0 {
                            continue;
                        }
                        let keys = *completed_keys;
                        completed_tables += 1;
                        if let Some(report) = progress.as_mut() {
                            report(DuckdbProgress::Event(ProgressEvent::DataTableStart {
                                index: completed_tables,
                                total: total_tables,
                                table_name,
                                keys,
                            }));
                            report(DuckdbProgress::Event(ProgressEvent::DataTableEnd));
                        }
                    },
                    DataWriteWorkerEvent::Finished {
                        worker_id,
                        completed,
                    } => {
                        if let Some(report) = progress.as_mut() {
                            report(DuckdbProgress::Event(ProgressEvent::DataWorkerFinished {
                                worker_id,
                                completed,
                            }));
                        }
                    },
                }
            }

            Self::report_duckdb_progress(progress, "Finalizing external parquet files");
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
            let staged_files = results.into_iter().collect::<Result<Vec<_>>>()?;
            if completed_tables != total_tables {
                return Err(eyre!(
                    "Data workers stopped before all tables completed ({completed_tables}/{total_tables})"
                ));
            }
            Ok(staged_files)
        })?;

        Self::report_duckdb_progress(progress, "Creating external parquet data views");
        self.create_external_parquet_data_views(con, &layout.root, &staged_files, progress)?;
        Ok(())
    }

    fn write_data_table_plans_to_parquet_files(
        &self,
        worker_idx: usize,
        queue: &DataWriteQueue,
        layout: &ExternalParquetLayout,
        materialized_period_data: Option<&MaterializedPeriodDataFiles>,
        worker_tx: &std::sync::mpsc::Sender<DataWriteWorkerEvent>,
    ) -> Result<std::collections::BTreeMap<String, Vec<std::path::PathBuf>>> {
        let mut completed = 0;
        let mut table_files = std::collections::BTreeMap::<String, Vec<std::path::PathBuf>>::new();

        while let Some((part_id, table_plan)) = queue.next()? {
            let worker_table_index = completed + 1;
            let table_name = table_plan.table_name.clone();
            let keys = table_plan.index_ids.len();
            let rows = u64::try_from(table_plan.estimated_values)?;
            worker_tx
                .send(DataWriteWorkerEvent::TableStarted {
                    worker_id: worker_idx,
                    index: worker_table_index,
                    table_name: table_name.clone(),
                    keys,
                    rows,
                })
                .map_err(|_| eyre!("Data write progress receiver stopped"))?;

            let parquet_path = layout.part_path(&table_name, part_id)?;
            let mut writer = Self::open_data_parquet_writer(&parquet_path)?;
            self.write_data_table_to_parquet(
                &mut writer,
                &table_plan,
                materialized_period_data,
                |rows| {
                    worker_tx
                        .send(DataWriteWorkerEvent::TableProgress {
                            worker_id: worker_idx,
                            index: worker_table_index,
                            rows,
                        })
                        .map_err(|_| eyre!("Data write progress receiver stopped"))
                },
            )?;
            writer.close()?;

            table_files
                .entry(table_name.clone())
                .or_default()
                .push(parquet_path);

            completed = worker_table_index;
            worker_tx
                .send(DataWriteWorkerEvent::TableCompleted {
                    worker_id: worker_idx,
                    index: worker_table_index,
                    table_name,
                    keys,
                    rows,
                })
                .map_err(|_| eyre!("Data write progress receiver stopped"))?;
        }
        worker_tx
            .send(DataWriteWorkerEvent::Finished {
                worker_id: worker_idx,
                completed,
            })
            .map_err(|_| eyre!("Data write progress receiver stopped"))?;

        Ok(table_files)
    }

    fn write_data_table_to_parquet(
        &self,
        writer: &mut ArrowWriter<std::fs::File>,
        plan: &DataTableWritePlan,
        materialized_period_data: Option<&MaterializedPeriodDataFiles>,
        report_rows: impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        self.write_data_table_batches(
            plan,
            materialized_period_data,
            |record_batch| {
                writer.write(&record_batch)?;
                Ok(())
            },
            report_rows,
        )
    }

    fn write_data_table_batches(
        &self,
        plan: &DataTableWritePlan,
        materialized_period_data: Option<&MaterializedPeriodDataFiles>,
        mut write_batch: impl FnMut(RecordBatch) -> Result<()>,
        mut report_rows: impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        let mut chunk_buf = vec![0u8; (DATA_APPEND_BATCH_VALUES as usize) * 8];
        let mut batches = data_batches::Buffer::new(DATA_APPEND_BATCH_VALUES as usize);
        let mut written_rows = 0u64;
        let mut last_report = std::time::Instant::now();
        let mut write_and_report = |batch: RecordBatch| {
            let rows = batch.num_rows() as u64;
            write_batch(batch)?;
            written_rows = written_rows
                .checked_add(rows)
                .ok_or_else(|| eyre!("Written data row count exceeds u64"))?;
            if last_report.elapsed() >= std::time::Duration::from_millis(200) {
                report_rows(written_rows)?;
                last_report = std::time::Instant::now();
            }
            Ok(())
        };
        for index_id in plan.index_ids.iter().copied() {
            let ki = self.key_index(index_id)?;
            let key_id = ki.key_id;
            let key = self.key(key_id)?;

            if ki.position % 8 != 0 {
                return Err(eyre!(
                    "BIN position misaligned for key_id {} (pos_bytes={})",
                    key_id,
                    ki.position
                ));
            }

            let task = DataRangeWriteTask {
                key_id,
                sample_id: key.sample_id,
                band_id: key.band_id,
                membership_id: key.membership_id,
                period_type_id: ki.period_type_id,
                position: ki.position,
                start_value_index: 0,
                value_count: ki.length,
                period_offset: ki.period_offset,
            };
            self.write_data_range_task_batches(
                &task,
                materialized_period_data,
                &mut chunk_buf,
                |batch| batches.push(batch, &mut write_and_report),
            )?;
        }

        batches.flush(&mut write_and_report)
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

    fn write_data_range_task_batches(
        &self,
        task: &DataRangeWriteTask,
        materialized_period_data: Option<&MaterializedPeriodDataFiles>,
        chunk_buf: &mut [u8],
        mut write_batch: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        if let Some(file) = materialized_period_data.and_then(|data| data.get(task.period_type_id))
        {
            return Self::write_data_range_task_batches_from_file(
                file,
                task,
                chunk_buf,
                &mut write_batch,
            );
        }

        let period_data = self
            .period_data
            .get(&task.period_type_id)
            .ok_or_else(|| eyre!("period type not found: {}", task.period_type_id))?;
        let mut value_offset = 0u64;

        while value_offset < task.value_count {
            let chunk_values = (task.value_count - value_offset).min(DATA_APPEND_BATCH_VALUES);
            let chunk_bytes = Self::data_chunk_byte_len(task.key_id, chunk_values)?;
            let offset_delta = value_offset
                .checked_mul(8)
                .ok_or_else(|| eyre!("Byte offset overflow for key_id {}", task.key_id))?;
            let chunk_offset = task
                .position
                .checked_add(offset_delta)
                .ok_or_else(|| eyre!("Byte offset overflow for key_id {}", task.key_id))?;

            period_data
                .read_exact_at(chunk_offset, &mut chunk_buf[..chunk_bytes])
                .map_err(|err| {
                    eyre!(
                        "Failed reading period data for key_id {} at byte offset {}: {}",
                        task.key_id,
                        chunk_offset,
                        err
                    )
                })?;

            Self::write_data_range_batch(
                task,
                value_offset,
                &chunk_buf[..chunk_bytes],
                &mut write_batch,
            )?;
            value_offset = value_offset
                .checked_add(chunk_values)
                .ok_or_else(|| eyre!("Value index overflow for key_id {}", task.key_id))?;
        }

        Ok(())
    }

    fn write_data_range_task_batches_from_file(
        file: &std::fs::File,
        task: &DataRangeWriteTask,
        chunk_buf: &mut [u8],
        write_batch: &mut impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        let mut value_offset = 0u64;

        while value_offset < task.value_count {
            let chunk_values = (task.value_count - value_offset).min(DATA_APPEND_BATCH_VALUES);
            let chunk_bytes = Self::data_chunk_byte_len(task.key_id, chunk_values)?;
            let offset_delta = value_offset
                .checked_mul(8)
                .ok_or_else(|| eyre!("Byte offset overflow for key_id {}", task.key_id))?;
            let chunk_offset = task
                .position
                .checked_add(offset_delta)
                .ok_or_else(|| eyre!("Byte offset overflow for key_id {}", task.key_id))?;

            Self::read_exact_at(file, chunk_offset, &mut chunk_buf[..chunk_bytes]).map_err(
                |err| {
                    eyre!(
                        "Failed reading materialized period data for key_id {} at byte offset {}: {}",
                        task.key_id,
                        chunk_offset,
                        err
                    )
                },
            )?;

            Self::write_data_range_batch(
                task,
                value_offset,
                &chunk_buf[..chunk_bytes],
                write_batch,
            )?;
            value_offset = value_offset
                .checked_add(chunk_values)
                .ok_or_else(|| eyre!("Value index overflow for key_id {}", task.key_id))?;
        }

        Ok(())
    }

    fn write_data_range_batch(
        task: &DataRangeWriteTask,
        value_offset: u64,
        bytes: &[u8],
        write_batch: &mut impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        let metadata = DataValueMetadata {
            key_id: task.key_id,
            sample_id: task.sample_id,
            band_id: task.band_id,
            membership_id: task.membership_id,
            period_offset: task.period_offset,
            start_value_index: task
                .start_value_index
                .checked_add(value_offset)
                .ok_or_else(|| eyre!("Value index overflow for key_id {}", task.key_id))?,
        };
        write_batch(metadata.record_batch(bytes)?)?;

        Ok(())
    }

    fn data_chunk_byte_len(key_id: i64, chunk_values: u64) -> Result<usize> {
        let chunk_bytes_u64 = chunk_values
            .checked_mul(8)
            .ok_or_else(|| eyre!("Chunk size overflow for key_id {}", key_id))?;
        usize::try_from(chunk_bytes_u64)
            .map_err(|_| eyre!("Chunk size exceeds usize for key_id {}", key_id))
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

    /// Name of the DuckDB file inside a staging tempdir. The staging tempdir
    /// is created in the same directory as the final destination so that
    /// `std::fs::rename` from `staging_db_path` to the destination is an
    /// atomic move on the same filesystem.
    const STAGING_DB_FILENAME: &'static str = "stage.duckdb";

    fn open_duckdb_write_connection(
        db_path: &std::path::Path,
    ) -> Result<(duckdb::Connection, tempfile::TempDir)> {
        let staging_parent = Self::duckdb_staging_parent(db_path);
        let staging_dir = tempfile::Builder::new()
            .prefix("plexos2duckdb-stage-")
            .tempdir_in(staging_parent)?;
        let staging_path = Self::staging_db_path(&staging_dir);
        let con = duckdb::Connection::open(staging_path)?;
        Ok((con, staging_dir))
    }

    fn staging_db_path(staging_dir: &tempfile::TempDir) -> std::path::PathBuf {
        staging_dir.path().join(Self::STAGING_DB_FILENAME)
    }

    fn duckdb_staging_parent(db_path: &std::path::Path) -> std::path::PathBuf {
        db_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."))
            .to_path_buf()
    }

    fn check_destination_wal(db_path: &std::path::Path) -> Result<()> {
        let mut wal = db_path.as_os_str().to_owned();
        wal.push(".wal");
        let wal = std::path::Path::new(&wal);
        // Even a dangling link occupies the sidecar name. Never replay or remove a WAL.
        match wal.symlink_metadata() {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(eyre!("cannot check DuckDB WAL {}: {err}", wal.display())),
            Ok(_) => Err(eyre!(
                "refusing to publish DuckDB while WAL {} exists; close the writer and recover the original database first",
                wal.display()
            )),
        }
    }

    fn lock_existing_destination(db_path: &std::path::Path) -> Result<Option<std::fs::File>> {
        let dest = match db_path.symlink_metadata() {
            Ok(meta) if meta.is_file() => meta,
            Ok(_) => {
                return Err(eyre!(
                    "refusing to replace non-regular file {}",
                    db_path.display()
                ));
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        Self::check_destination_wal(db_path)?;
        Self::lock_destination(db_path, dest)
            .map(Some)
            .map_err(|err| {
                eyre!(
                    "cannot lock DuckDB destination {} for replacement (possibly in use): {err}",
                    db_path.display()
                )
            })
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn lock_destination(
        db_path: &std::path::Path,
        dest: std::fs::Metadata,
    ) -> Result<std::fs::File> {
        use std::os::unix::{
            fs::{MetadataExt, OpenOptionsExt},
            io::AsRawFd,
        };

        // DuckDB takes process-owned F_SETLK locks. Closing *any* descriptor for
        // that inode would release this process's locks, even on a failed probe.
        // Check our descriptors (including aliases) before opening the file.
        let fd_dir = if cfg!(target_os = "linux") {
            "/proc/self/fd"
        } else {
            "/dev/fd"
        };
        for entry in std::fs::read_dir(fd_dir)? {
            let fd = entry?
                .file_name()
                .to_string_lossy()
                .parse::<libc::c_int>()?;
            let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
            // SAFETY: fstat writes a stat on success; descriptors can disappear
            // during enumeration, in which case the kernel returns EBADF.
            if unsafe { libc::fstat(fd, stat.as_mut_ptr()) } == -1 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::EBADF) {
                    continue;
                }
                return Err(err.into());
            }
            // SAFETY: fstat succeeded above.
            let stat = unsafe { stat.assume_init() };
            if stat.st_dev == dest.dev() as _ && stat.st_ino == dest.ino() as _ {
                return Err(eyre!("destination is already open in this process"));
            }
        }

        // An open-file-description lock conflicts with DuckDB's record locks
        // (unlike flock), even in this process. Do not open through DuckDB:
        // that could initialize, recover or checkpoint the old file.
        let file = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(db_path)?;
        // SAFETY: all fields of flock are integers. Start and length zero
        // cover the whole file, and the descriptor outlives the fcntl call.
        let mut lock: libc::flock = unsafe { std::mem::zeroed() };
        lock.l_type = libc::F_WRLCK as _;
        lock.l_whence = libc::SEEK_SET as _;
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_OFD_SETLK, &lock) } == -1 {
            return Err(std::io::Error::last_os_error().into());
        }
        let locked = file.metadata()?;
        let current = db_path.symlink_metadata()?;
        for meta in [dest, current] {
            if (locked.dev(), locked.ino()) != (meta.dev(), meta.ino()) {
                return Err(eyre!("destination changed during publication"));
            }
        }
        Ok(file)
    }

    #[cfg(windows)]
    fn lock_destination(db_path: &std::path::Path, _: std::fs::Metadata) -> Result<std::fs::File> {
        use std::os::windows::fs::OpenOptionsExt;
        // DuckDB writers allow deletion but deny read access. Deny new opens
        // for reading/writing ourselves, while still allowing the rename.
        const FILE_SHARE_DELETE: u32 = 4;
        Ok(std::fs::OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_DELETE)
            .open(db_path)?)
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    fn lock_destination(_: &std::path::Path, _: std::fs::Metadata) -> Result<std::fs::File> {
        Err(eyre!(
            "cannot safely lock an existing DuckDB on this platform"
        ))
    }

    /// Finalize the staging DuckDB and move it into place at `db_path`.
    ///
    /// The staging file lives beside the destination so it can be published
    /// on the same filesystem without copying the completed database.
    ///
    /// Safety notes for future editors:
    /// * All views in the staging DB must use unqualified catalog names
    ///   (e.g. `raw.foo`, not `stage.raw.foo`). DuckDB derives the catalog
    ///   name from the filename at open time, so a qualified reference
    ///   would break once the file is renamed to `db_path`'s stem.
    /// * `con` is dropped before the rename so the file handle is closed
    ///   and any WAL sidecar is finalized/removed by the checkpoint.
    fn persist_duckdb_database(
        con: duckdb::Connection,
        staging_dir: tempfile::TempDir,
        db_path: &std::path::Path,
        overwrite: bool,
    ) -> Result<()> {
        con.execute_batch("PRAGMA force_checkpoint;")?;
        con.execute_batch("CHECKPOINT;")?;
        drop(con);

        let staged = Self::staging_db_path(&staging_dir);
        let result = if overwrite && let Some(_guard) = Self::lock_existing_destination(db_path)? {
            // Recheck under the lock. It protects the old inode through rename,
            // not arbitrary concurrent changes to the directory entries.
            Self::check_destination_wal(db_path)?;
            std::fs::rename(&staged, db_path)
        } else {
            // Even with --force, never overwrite a file that appeared after the check.
            let temp_path = tempfile::TempPath::try_from_path(&staged)?;
            Self::check_destination_wal(db_path)?;
            temp_path
                .persist_noclobber(db_path)
                .map_err(|err| err.error)
        };
        result.map_err(|err| {
            eyre!(
                "failed to move staging DuckDB {} to {}: {err}",
                staged.display(),
                db_path.display(),
            )
        })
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

    fn populate_table_config(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
            CREATE TABLE raw.config (
                element VARCHAR,
                value VARCHAR
            );
        ",
        )?;

        let mut appender = con.appender_to_db("config", "raw")?;

        for (element, value) in &self.config {
            let value_str = &value.clone().unwrap_or_default();
            appender.append_row(&[element, value_str])?;
        }

        appender.flush()?;

        Ok(())
    }

    fn populate_table_plexos_parameters(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "CREATE TABLE raw.plexos_parameters (
                class_name VARCHAR,
                object_name VARCHAR,
                attribute_name VARCHAR,
                value VARCHAR
            );",
        )?;

        let Some(xml) = self.plexos_param_xml.as_deref() else {
            return Ok(());
        };
        let document = roxmltree::Document::parse(xml)
            .map_err(|error| eyre!("Failed to parse PLEXOS_Param.xml: {error}"))?;
        let root = document.root_element();
        if root.tag_name().name() != "UndocumentedParam" {
            return Err(eyre!(
                "Expected an UndocumentedParam root in PLEXOS_Param.xml"
            ));
        }

        let mut appender = con.appender_to_db("plexos_parameters", "raw")?;
        for record in root
            .children()
            .filter(|node| node.is_element() && node.tag_name().name() == "Attributes")
        {
            let values = ["Class", "Name", "Attribute", "Value"].map(|name| {
                record
                    .children()
                    .find(|node| node.is_element() && node.tag_name().name() == name)
                    .map(|node| node.text().unwrap_or_default())
            });
            appender.append_row(values)?;
        }
        appender.flush()?;
        Ok(())
    }

    fn populate_table_memberships(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TYPE object_kind AS ENUM ('object', 'relation');
              CREATE TABLE raw.memberships (
                membership_id BIGINT PRIMARY KEY,
                collection_id BIGINT,
                collection VARCHAR,
                child_id BIGINT,
                child_name VARCHAR,
                child_category VARCHAR,
                child_category_class VARCHAR,
                parent_id BIGINT,
                parent_name VARCHAR,
                parent_category VARCHAR,
                parent_category_class VARCHAR,
                child_class_id BIGINT,
                child_class_name VARCHAR,
                parent_class_id BIGINT,
                parent_class_name VARCHAR,
                kind object_kind,
              );
              ",
        )?;

        let mut appender = con.appender_to_db("memberships", "raw")?;

        for membership in self.membership.values() {
            let child = self.object(membership.child_object_id)?;
            let parent = self.object(membership.parent_object_id)?;
            let child_category = self.category(child.category_id)?;
            let child_category_class = self.class(child_category.class_id)?;
            let child_class = self.class(membership.child_class_id)?;
            let parent_category = self.category(parent.category_id)?;
            let parent_category_class = self.class(parent_category.class_id)?;
            let parent_class = self.class(membership.parent_class_id)?;
            let collection_name = self.collection_name(membership.collection_id)?;
            let kind = if self.is_object(membership.collection_id)? {
                "object"
            } else {
                "relation"
            }
            .to_string();

            appender.append_row(duckdb::params![
                membership.membership_id,
                membership.collection_id,
                collection_name,
                child.object_id,
                child.name,
                child_category.name,
                child_category_class.name,
                parent.object_id,
                parent.name,
                parent_category.name,
                parent_category_class.name,
                child.class_id,
                child_class.name,
                parent.class_id,
                parent_class.name,
                kind,
            ])?;
        }

        appender.flush()?;

        Ok(())
    }

    fn populate_table_collections(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.collections (
                collection_id BIGINT PRIMARY KEY,
                parent_class_id BIGINT,
                child_class_id BIGINT,
                name VARCHAR,
                complement_name VARCHAR
              );
              ",
        )?;

        let mut appender = con.appender_to_db("collections", "raw")?;

        for collection in self.collection.values() {
            appender.append_row(duckdb::params![
                collection.collection_id,
                collection.parent_class_id,
                collection.child_class_id,
                collection.name,
                collection.complement_name
            ])?;
        }

        appender.flush()?;

        Ok(())
    }

    fn populate_table_classes(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.classes (
                class_id BIGINT PRIMARY KEY,
                name VARCHAR,
                class_group_id BIGINT
              );
              ",
        )?;

        let mut appender = con.appender_to_db("classes", "raw")?;

        for class in self.class.values() {
            appender.append_row(duckdb::params![
                class.class_id,
                class.name,
                class.class_group_id
            ])?;
        }

        appender.flush()?;

        Ok(())
    }

    fn populate_table_class_groups(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.class_groups (
                class_group_id BIGINT PRIMARY KEY,
                name VARCHAR
              );
              ",
        )?;

        let mut appender = con.appender_to_db("class_groups", "raw")?;

        for class_group in self.class_group.values() {
            appender.append_row(duckdb::params![
                class_group.class_group_id,
                class_group.name
            ])?;
        }

        appender.flush()?;

        Ok(())
    }

    fn populate_table_categories(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.categories (
                category_id BIGINT PRIMARY KEY,
                class_id BIGINT,
                rank BIGINT,
                name VARCHAR
              );
              ",
        )?;

        let mut appender = con.appender_to_db("categories", "raw")?;

        for category in self.category.values() {
            appender.append_row(duckdb::params![
                category.category_id,
                category.class_id,
                category.rank,
                category.name
            ])?;
        }

        appender.flush()?;

        Ok(())
    }

    fn populate_table_bands(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.bands (
                band_id BIGINT PRIMARY KEY,
              );
              ",
        )?;

        let mut appender = con.appender_to_db("bands", "raw")?;

        for band in self.band.values() {
            appender.append_row(duckdb::params![band])?;
        }

        appender.flush()?;

        Ok(())
    }

    fn populate_table_models(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.models (
                model_id BIGINT PRIMARY KEY,
                name VARCHAR
              );
              ",
        )?;

        let mut appender = con.appender_to_db("models", "raw")?;

        for model in self.model.values() {
            appender.append_row(duckdb::params![model.model_id, model.name])?;
        }

        appender.flush()?;

        Ok(())
    }

    fn populate_table_objects(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.objects (
                object_id BIGINT PRIMARY KEY,
                class_id BIGINT,
                name VARCHAR,
                category_id BIGINT,
                index BIGINT,
                is_show BOOLEAN,
              );
              ",
        )?;

        let mut appender = con.appender_to_db("objects", "raw")?;

        for object in self.object.values() {
            appender.append_row(duckdb::params![
                object.object_id,
                object.class_id,
                object.name,
                object.category_id,
                object.index,
                object.show,
            ])?;
        }

        appender.flush()?;

        Ok(())
    }

    fn populate_table_keys(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.keys (
                key_id BIGINT PRIMARY KEY,
                membership_id BIGINT,
                model_id BIGINT,
                phase_id BIGINT,
                property_id BIGINT,
                is_summary BOOLEAN,
                band_id BIGINT,
                sample_id BIGINT,
                timeslice_id BIGINT
              );
              ",
        )?;

        let mut appender = con.appender_to_db("keys", "raw")?;

        for key in self.key.values() {
            appender.append_row(duckdb::params![
                key.key_id,
                key.membership_id,
                key.model_id,
                key.phase_id,
                key.property_id,
                key.is_summary,
                key.band_id,
                key.sample_id,
                key.timeslice_id
            ])?;
        }

        appender.flush()?;

        Ok(())
    }

    fn populate_table_key_indexes(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.key_indexes (
                key_id BIGINT,
                period_type_id BIGINT,
                position UBIGINT,
                length UBIGINT,
                period_offset BIGINT,
                PRIMARY KEY (key_id, period_type_id)
              );
              ",
        )?;

        let mut appender = con.appender_to_db("key_indexes", "raw")?;

        for key_index in &self.key_index {
            appender.append_row(duckdb::params![
                key_index.key_id,
                key_index.period_type_id,
                key_index.position,
                key_index.length,
                key_index.period_offset
            ])?;
        }

        appender.flush()?;

        Ok(())
    }

    fn populate_table_properties(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.properties (
                property_id BIGINT PRIMARY KEY,
                name VARCHAR,
                summary_name VARCHAR,
                enum_id BIGINT,
                unit_id BIGINT,
                summary_unit_id BIGINT,
                is_multi_band BOOLEAN,
                is_period BOOLEAN,
                is_summary BOOLEAN,
                collection_id BIGINT,
              );
              ",
        )?;
        let mut appender = con.appender_to_db("properties", "raw")?;
        for (_, property) in self.property.iter() {
            appender.append_row(duckdb::params![
                property.property_id,
                property.name,
                property.summary_name,
                property.enum_id,
                property.unit_id,
                property.summary_unit_id,
                property.is_multi_band,
                property.is_period,
                property.is_summary,
                property.collection_id,
            ])?;
        }
        appender.flush()?;

        Ok(())
    }

    fn populate_table_timeslices(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.timeslices (
                timeslice_id BIGINT PRIMARY KEY,
                timeslice_name VARCHAR,
              );
              ",
        )?;
        let mut appender = con.appender_to_db("timeslices", "raw")?;
        for (_, timeslice) in self.timeslice.iter() {
            appender.append_row(duckdb::params![timeslice.timeslice_id, timeslice.name])?;
        }
        appender.flush()?;

        Ok(())
    }

    fn populate_table_samples(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.samples (
                sample_id BIGINT,
                sample_name VARCHAR,
                sample_phase_id BIGINT,
                sample_weight DOUBLE,
                PRIMARY KEY (sample_id, sample_phase_id)
              );
              ",
        )?;
        let mut appender = con.appender_to_db("samples", "raw")?;
        let mut weighted_samples = std::collections::HashSet::new();
        for sample_weight in &self.sample_weight {
            let sample = self.sample(sample_weight.sample_id)?;
            appender.append_row(duckdb::params![
                sample.sample_id,
                sample.name,
                sample_weight.phase_id,
                sample_weight.weight
            ])?;
            weighted_samples.insert(sample.sample_id);
        }
        for sample in self.sample.values() {
            if !weighted_samples.contains(&sample.sample_id) {
                appender.append_row(duckdb::params![sample.sample_id, sample.name, 0, 0.0])?;
            }
        }
        appender.flush()?;

        Ok(())
    }

    fn populate_table_units(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.units (
                unit_id BIGINT PRIMARY KEY,
                unit_name VARCHAR,
                lang_id BIGINT,
              );
              ",
        )?;
        let mut appender = con.appender_to_db("units", "raw")?;
        for (_, unit) in self.unit.iter() {
            appender.append_row(duckdb::params![unit.id, unit.value, unit.lang_id])?;
        }
        appender.flush()?;

        Ok(())
    }

    fn populate_table_memo_objects(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.memo_objects (
                object_id BIGINT,
                column_id BIGINT,
                value VARCHAR,
              );
              ",
        )?;
        let mut appender = con.appender_to_db("memo_objects", "raw")?;
        for memo in &self.memo_object {
            appender.append_row(duckdb::params![memo.object_id, memo.column_id, memo.value])?;
        }
        appender.flush()?;

        Ok(())
    }

    fn populate_table_custom_columns(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.custom_columns (
                column_id BIGINT PRIMARY KEY,
                name VARCHAR,
                position BIGINT,
                class_id BIGINT,
              );
              ",
        )?;
        let mut appender = con.appender_to_db("custom_columns", "raw")?;
        for (_, column) in self.custom_column.iter() {
            appender.append_row(duckdb::params![
                column.column_id,
                column.name,
                column.position,
                column.class_id
            ])?;
        }
        appender.flush()?;

        Ok(())
    }

    fn populate_table_attribute_data(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.attribute_data (
                object_id BIGINT,
                attribute_id BIGINT,
                value VARCHAR,
              );
              ",
        )?;
        let mut appender = con.appender_to_db("attribute_data", "raw")?;
        for data in &self.attribute_data {
            appender.append_row(duckdb::params![
                data.object_id,
                data.attribute_id,
                data.value
            ])?;
        }
        appender.flush()?;

        Ok(())
    }

    fn populate_table_attributes(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch(
            "
              CREATE TABLE raw.attributes (
                attribute_id BIGINT PRIMARY KEY,
                name VARCHAR,
                lang_id BIGINT,
                class_id BIGINT,
                description VARCHAR,
              );
              ",
        )?;

        let mut appender = con.appender_to_db("attributes", "raw")?;
        for (_, attribute) in self.attribute.iter() {
            appender.append_row(duckdb::params![
                attribute.attribute_id,
                attribute.name,
                attribute.lang_id,
                attribute.class_id,
                attribute.description
            ])?;
        }
        appender.flush()?;

        Ok(())
    }

    fn populate_table_metadata(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        con.execute_batch("CREATE TABLE main.plexos2duckdb (\n  key TEXT,\n  value TEXT\n);")?;

        let mut appender = con.appender("plexos2duckdb")?;
        appender.append_row(duckdb::params!["plexos2duckdb_version", utils::version()])?;
        appender.append_row(duckdb::params![
            "duckdb_file_created_at",
            chrono::Utc::now().to_string()
        ])?;
        appender.append_row(duckdb::params!["plexos_file", self.file.to_str()])?;
        appender.append_row(duckdb::params!["model_name", self.model_name()])?;

        if let Some(log) = self.simulation_log.as_ref() {
            appender.append_row(duckdb::params!["simulation_log", log])?;
        }
        if let Some(run_stats) = self.run_stats.as_ref() {
            appender.append_row(duckdb::params!["run_stats", run_stats])?;
        }
        if let Some(xml) = self.plexos_param_xml.as_ref() {
            appender.append_row(duckdb::params!["plexos_param_xml", xml])?;
        }
        appender.flush()?;
        Ok(())
    }

    fn populate_table_timestamps_block(
        &self,
        con: &mut duckdb::Connection,
        _progress: &mut Option<&mut dyn FnMut(DuckdbProgress)>,
    ) -> Result<()> {
        for (name, rows) in self.timestamp_block.iter() {
            con.execute_batch(&format!(
                "
                  CREATE TABLE raw.timestamp_block_{name} (
                    block_id BIGINT,
                    datetime TIMESTAMP,
                  );
                ",
            ))?;

            let mut appender = con.appender_to_db(&format!("timestamp_block_{name}"), "raw")?;
            for (block_id, datetime) in rows {
                appender.append_row(duckdb::params![block_id, datetime])?;
            }
            appender.flush()?;
        }

        Ok(())
    }

    fn populate_result_tables(
        &self,
        con: &mut duckdb::Connection,
        data_tables: &[&DataTable],
    ) -> Result<()> {
        con.execute_batch(
            "CREATE TABLE processed.result_tables (
                table_name VARCHAR PRIMARY KEY,
                report_path VARCHAR[] NOT NULL,
                phase_id BIGINT NOT NULL,
                phase VARCHAR NOT NULL,
                period_type_id BIGINT NOT NULL,
                period VARCHAR NOT NULL,
                parent_class_id BIGINT NOT NULL,
                parent_class VARCHAR NOT NULL,
                child_class_id BIGINT NOT NULL,
                child_class VARCHAR NOT NULL,
                collection_id BIGINT NOT NULL,
                collection VARCHAR NOT NULL,
                property_id BIGINT NOT NULL,
                property VARCHAR NOT NULL,
                is_summary BOOLEAN NOT NULL
            );",
        )?;

        let mut appender = con.appender_to_db("result_tables", "processed")?;
        for table in data_tables {
            let key = table.key;
            // Store the path separately so readers never need to parse a SQL identifier.
            let report_path = duckdb::types::Value::List(
                table
                    .report_path
                    .iter()
                    .cloned()
                    .map(duckdb::types::Value::Text)
                    .collect(),
            );
            appender.append_row(duckdb::params![
                table.name,
                report_path,
                key.phase.id(),
                key.phase.name(),
                key.period_type_id,
                self.period_name(key.period_type_id),
                table.parent_class_id,
                table.parent_class,
                table.child_class_id,
                table.child_class,
                key.collection_id,
                table.collection,
                key.property_id,
                table.property,
                key.is_summary,
            ])?;
        }
        appender.flush()?;
        Ok(())
    }

    fn create_report_views(
        &self,
        con: &mut duckdb::Connection,
        data_tables: &[&DataTable],
    ) -> Result<()> {
        con.execute_batch("CREATE SCHEMA IF NOT EXISTS report;")?;

        for table in data_tables {
            let phase_id = table.key.phase.id();
            let phase_name = table.key.phase.name();
            let period_name = self.period_name(table.key.period_type_id);
            let table_ident = Self::quote_ident(&table.name);
            let [.., property_segment] = &table.report_path;
            let property_name = Self::sql_string_literal(property_segment);
            let timestamp_block_name = format!("{phase_name}__{period_name}");
            let (timestamp_select, timestamp_join, timestamp_order) = if self
                .timestamp_block
                .contains_key(timestamp_block_name.as_str())
            {
                (
                    "p.datetime AS timestamp,
                  p.interval_length AS interval_length,"
                        .to_string(),
                    format!(
                        "LEFT JOIN processed.timestamp_block_{timestamp_block_name} p ON d.block_id = p.block_id"
                    ),
                    "p.datetime",
                )
            } else {
                (
                    "NULL::TIMESTAMP AS timestamp,
                  NULL::BIGINT AS interval_length,"
                        .to_string(),
                    String::new(),
                    "d.block_id",
                )
            };
            // System is a parent too, so consumers can use the same columns in every report.
            con.execute_batch(&format!(
                "
                CREATE VIEW report.{table_ident} AS SELECT
                  d.band_id AS band,
                  s.sample_name,
                  m.parent_name,
                  m.child_name,
                  m.child_category AS category,
                  {timestamp_select}
                  '{property_name}' AS property,
                  d.value AS value,
                  pr.unit AS unit,
                  FROM
                    data.{table_ident} d
                    LEFT JOIN (
                      SELECT sample_id, sample_name
                      FROM raw.samples
                      QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY sample_id
                        ORDER BY sample_phase_id = {phase_id} DESC, sample_phase_id
                      ) = 1
                    ) s ON d.sample_id = s.sample_id
                    LEFT JOIN processed.memberships m ON d.membership_id = m.membership_id
                    {timestamp_join}
                    LEFT JOIN raw.keys k ON d.key_id = k.key_id
                    LEFT JOIN processed.properties pr ON k.property_id = pr.property_id AND k.is_summary = pr.is_summary
                  ORDER BY
                    d.band_id,
                    s.sample_id,
                    m.membership_id,
                    {timestamp_order}
                  ;
                  ",
            ))?;
        }

        Ok(())
    }

    fn create_processed_views(&self, con: &mut duckdb::Connection) -> Result<()> {
        con.execute_batch("CREATE SCHEMA IF NOT EXISTS processed;")?;

        // Interval blocks have one row per interval, grouped by phase period; other blocks
        // already have one row per period, so one aggregation serves both.
        for name in self.timestamp_block.keys() {
            con.execute_batch(&format!(
                "
                CREATE VIEW processed.timestamp_block_{name} AS
                  SELECT
                      block_id,
                      MIN(datetime) AS datetime,
                      COUNT(*) AS interval_length
                  FROM
                      raw.timestamp_block_{name}
                  GROUP BY
                      block_id;
                ",
            ))?;
        }

        con.execute_batch(
            "

        CREATE VIEW processed.classes AS
          SELECT
            c.class_id,
            c.name AS class,
            cg.name AS class_group
          FROM raw.classes c
          LEFT JOIN raw.class_groups cg
            ON c.class_group_id = cg.class_group_id;

        CREATE VIEW processed.objects AS
          SELECT
            o.object_id AS id,
            o.name AS name,
            cat.name AS category,
            c.class_group AS class_group,
            c.class AS class
          FROM raw.objects o
          JOIN processed.classes c
            ON o.class_id = c.class_id
          JOIN raw.categories cat
            ON o.category_id = cat.category_id;

        CREATE VIEW processed.properties AS
            SELECT
              p.property_id,
              false AS is_summary,
              c.name AS collection,
              p.name AS property,
              u.unit_name AS unit,
            FROM raw.properties p
            LEFT JOIN raw.collections c
              ON p.collection_id = c.collection_id
            LEFT JOIN raw.units u
              ON p.unit_id = u.unit_id
          UNION ALL
            SELECT
              p.property_id,
              true AS is_summary,
              c.name AS collection,
              p.summary_name AS property,
              u.unit_name AS unit,
            FROM raw.properties p
            LEFT JOIN raw.collections c
              ON p.collection_id = c.collection_id
            LEFT JOIN raw.units u
              ON p.summary_unit_id = u.unit_id;

        CREATE VIEW processed.memberships AS
          SELECT
            m.membership_id membership_id,
            m.parent_id parent_id,
            m.child_id child_id,
            c.name collection,
            p.name parent_name,
            p.class parent_class,
            p.class_group parent_group,
            p.category parent_category,
            ch.name child_name,
            ch.class child_class,
            ch.class_group child_group,
            ch.category child_category,
            m.kind kind,
          FROM raw.memberships m
          JOIN raw.collections c
            ON c.collection_id = m.collection_id
          JOIN processed.objects p
            ON p.id = m.parent_id
          JOIN processed.objects ch
            ON ch.id = m.child_id
          ",
        )?;

        Ok(())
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

    fn attribute(&self, attribute_id: i64) -> Result<&Attribute> {
        self.attribute
            .get(&attribute_id)
            .ok_or_else(|| eyre!("Attribute not found for {attribute_id}"))
    }

    fn object_name(&self, object_id: i64) -> Result<String> {
        let object = self.object(object_id)?;
        let class = self.class(object.class_id)?;
        let category = self.category(object.category_id)?;

        Ok(format!("{}_{}_{}", class.name, category.name, object.name))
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

    fn band(&self, band_id: i64) -> Result<&Band> {
        self.band
            .get(&band_id)
            .ok_or_else(|| eyre!("Band not found for {band_id}"))
    }

    fn sample(&self, sample_id: i64) -> Result<&Sample> {
        self.sample
            .get(&sample_id)
            .ok_or_else(|| eyre!("Sample not found for {sample_id}"))
    }

    fn timeslice(&self, timeslice_id: i64) -> Result<&Timeslice> {
        self.timeslice
            .get(&timeslice_id)
            .ok_or_else(|| eyre!("Timeslice not found for {timeslice_id}"))
    }

    fn key_index(&self, index_id: usize) -> Result<&KeyIndex> {
        self.key_index
            .get(index_id)
            .ok_or_else(|| eyre!("Key index not found at position {index_id}"))
    }

    fn membership_name(&self, membership_id: i64) -> Result<String> {
        let membership = self.membership(membership_id)?;
        let collection_name = self.collection_name(membership.collection_id)?;
        let child_class = self.class(membership.child_class_id)?;
        let parent_class = self.class(membership.parent_class_id)?;
        let parent_object = self.object(membership.parent_object_id)?;
        let child_object = self.object(membership.child_object_id)?;
        Ok(format!(
            "{}_{}_{}_{}_{}",
            collection_name,
            parent_class.name,
            child_class.name,
            parent_object.name,
            child_object.name
        ))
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
    use std::io::{Read as _, Write as _};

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

    #[test]
    fn parquet_parts_follow_sample_order_even_when_larger_parts_run_first() -> Result<()> {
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
        let mut plan = DataTableWritePlan {
            table_name: "Generation".into(),
            index_ids: vec![0, 1, 2, 3],
            estimated_values: 400_000,
        };
        dataset.order_parquet_series(&mut plan.index_ids)?;
        let queue = DataWriteQueue::new(dataset.partition_data_table_plans(vec![plan], 2)?);
        let (part, larger) = queue.next()?.unwrap();
        assert_eq!((part, larger.index_ids), (1, vec![0]));
        let (part, smaller) = queue.next()?.unwrap();
        assert_eq!((part, smaller.index_ids), (0, vec![3, 2, 1]));
        assert!(queue.next()?.is_none());
        Ok(())
    }

    fn build_small_database() -> Result<(tempfile::TempDir, std::path::PathBuf)> {
        let output_dir = tempfile::TempDir::new()?;
        let db_path = output_dir.path().join("result.duckdb");
        let (con, stage_dir) = SolutionDataset::open_duckdb_write_connection(&db_path)?;

        con.execute_batch(
            "
              CREATE TABLE numbers(value INTEGER);
              INSERT INTO numbers VALUES (1), (2), (3);
            ",
        )?;
        SolutionDataset::persist_duckdb_database(con, stage_dir, &db_path, false)?;

        Ok((output_dir, db_path))
    }

    fn assert_small_database(db_path: &std::path::Path) -> Result<()> {
        let wal_path = std::path::PathBuf::from(format!("{}.wal", db_path.to_string_lossy()));
        assert!(
            db_path.exists(),
            "expected persisted database at {}",
            db_path.display()
        );
        assert!(
            db_path.is_file(),
            "expected persisted database to be a regular file at {}",
            db_path.display()
        );
        assert!(
            !wal_path.exists(),
            "expected checkpointed database without WAL sidecar at {}",
            wal_path.display()
        );

        // The staging tempdir lives beside the destination and must be gone
        // once `persist_duckdb_database` returns (renamed into place and
        // tempdir dropped).
        let parent = db_path.parent().expect("db_path has a parent");
        let leftover_stage_dirs: Vec<std::path::PathBuf> = std::fs::read_dir(parent)?
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("plexos2duckdb-stage-"))
            })
            .collect();
        assert!(
            leftover_stage_dirs.is_empty(),
            "expected no staging tempdirs beside {}, found {:?}",
            db_path.display(),
            leftover_stage_dirs,
        );

        let con = duckdb::Connection::open(db_path)?;
        let mut stmt = con.prepare("SELECT COUNT(*), SUM(value) FROM numbers;")?;
        let mut rows = stmt.query([])?;
        let row = rows
            .next()?
            .ok_or_else(|| eyre!("expected numbers query to return a row"))?;
        let row_count: i64 = row.get(0)?;
        let total: i64 = row.get(1)?;
        assert_eq!(row_count, 3);
        assert_eq!(total, 6);
        Ok(())
    }

    fn file_period_table_specs() -> [(&'static str, [f64; 3]); 4] {
        [
            ("MetricA", [1.0, 2.5, 3.75]),
            ("MetricB", [10.0, 11.5, 12.75]),
            ("MetricC", [20.0, 21.5, 22.75]),
            ("MetricD", [30.0, 31.5, 32.75]),
        ]
    }

    fn write_file_period_data_database(
        threads: usize,
    ) -> Result<(tempfile::TempDir, std::path::PathBuf)> {
        let output_dir = tempfile::TempDir::new()?;
        let bin_path = output_dir.path().join("t_data_0.BIN");
        let mut bin_file = std::fs::File::create(&bin_path)?;

        let mut key = indexmap::IndexMap::with_hasher(ahash::RandomState::new());
        let mut key_index = Vec::new();
        let mut data_tables = Vec::new();
        let mut byte_position = 0u64;

        for (table_idx, (property, values)) in file_period_table_specs().into_iter().enumerate() {
            for value in values {
                bin_file.write_all(&value.to_le_bytes())?;
            }

            let key_id = 100 + i64::try_from(table_idx)?;
            let sample_id = 200 + i64::try_from(table_idx)?;
            let band_id = 300 + i64::try_from(table_idx)?;
            let membership_id = 400 + i64::try_from(table_idx)?;
            let property_id = 500 + i64::try_from(table_idx)?;
            let period_offset = i64::try_from(table_idx)? * 10;
            key.insert(
                key_id,
                Key {
                    key_id,
                    phase_id: 4,
                    is_summary: false,
                    band_id,
                    membership_id,
                    model_id: 1,
                    property_id,
                    sample_id,
                    timeslice_id: 0,
                },
            );
            let index_id = key_index.len();
            key_index.push(KeyIndex {
                key_id,
                period_type_id: 0,
                length: u64::try_from(values.len())?,
                position: byte_position,
                period_offset,
            });
            let (parent_class, collection) = ("System", "FileFixture");
            let report_path =
                ["ST", "Interval", parent_class, collection, property].map(str::to_owned);
            data_tables.push(DataTable {
                key: DataTableKey {
                    phase: Phase::ST,
                    period_type_id: 0,
                    collection_id: 1,
                    property_id,
                    is_summary: false,
                },
                name: report_path.join("__"),
                report_path,
                parent_class_id: 1,
                parent_class: parent_class.to_owned(),
                child_class_id: 2,
                child_class: "FileFixture".to_owned(),
                collection: collection.to_owned(),
                property: property.to_owned(),
                index_ids: vec![index_id],
            });
            let bytes_written = u64::try_from(values.len())?
                .checked_mul(8)
                .ok_or_else(|| eyre!("test BIN byte length overflow"))?;
            byte_position = byte_position
                .checked_add(bytes_written)
                .ok_or_else(|| eyre!("test BIN byte position overflow"))?;
        }
        drop(bin_file);

        let mut period_data = indexmap::IndexMap::new();
        period_data.insert(0, std::fs::File::open(&bin_path)?);

        let base_time = chrono::DateTime::parse_from_rfc3339("2020-01-01T00:00:00Z")?
            .with_timezone(&chrono::Utc);
        let mut timestamp_block = std::collections::BTreeMap::new();
        let mut timestamps = Vec::new();
        for block_id in 1_i64..=40 {
            timestamps.push((block_id, base_time + chrono::Duration::hours(block_id - 1)));
        }
        timestamp_block.insert("ST__Interval".to_string(), timestamps);

        let dataset = SolutionDataset {
            file: output_dir.path().join("source.xml"),
            model_name_override: "file-period-data".to_string(),
            key,
            key_index,
            period_data: period_data
                .into_iter()
                .map(|(period_type_id, file)| (period_type_id, PeriodData::File(file)))
                .collect(),
            timestamp_block,
            data_tables,
            ..Default::default()
        };

        let db_path = output_dir
            .path()
            .join(format!("file_period_threads_{threads}.duckdb"));
        dataset
            .to_duckdb(&db_path)
            .with_data_write_threads(threads)
            .run()?;

        Ok((output_dir, db_path))
    }

    fn assert_file_period_data(db_path: &std::path::Path) -> Result<()> {
        let con = duckdb::Connection::open(db_path)?;
        for (table_idx, (property, expected_values)) in
            file_period_table_specs().into_iter().enumerate()
        {
            let table_name = format!("ST__Interval__System__FileFixture__{property}");
            let key_id = 100 + i64::try_from(table_idx)?;
            let sample_id = 200 + i64::try_from(table_idx)?;
            let band_id = 300 + i64::try_from(table_idx)?;
            let membership_id = 400 + i64::try_from(table_idx)?;
            let period_offset = i64::try_from(table_idx)? * 10;
            let table_ident = SolutionDataset::quote_ident(&table_name);
            let mut stmt = con.prepare(&format!(
                "SELECT key_id, sample_id, band_id, membership_id, block_id, value
                 FROM data.{table_ident}
                 ORDER BY block_id;"
            ))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, f64>(5)?,
                    ))
                })?
                .collect::<std::result::Result<Vec<_>, _>>()?;

            assert_eq!(rows.len(), expected_values.len());
            for (value_idx, row) in rows.into_iter().enumerate() {
                let expected_block_id = period_offset + i64::try_from(value_idx)? + 1;
                assert_eq!(row.0, key_id);
                assert_eq!(row.1, sample_id);
                assert_eq!(row.2, band_id);
                assert_eq!(row.3, membership_id);
                assert_eq!(row.4, expected_block_id);
                assert_eq!(row.5, expected_values[value_idx]);
            }
        }
        Ok(())
    }

    #[test]
    fn persist_database_renames_staging_file_into_place() -> Result<()> {
        let (_output_dir, db_path) = build_small_database()?;
        assert_small_database(&db_path)
    }

    fn publish_empty_database(db_path: &std::path::Path, overwrite: bool) -> Result<()> {
        let (con, stage_dir) = SolutionDataset::open_duckdb_write_connection(db_path)?;
        SolutionDataset::persist_duckdb_database(con, stage_dir, db_path, overwrite)
    }

    #[test]
    fn persist_database_preserves_wal_even_without_main_file() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("result.duckdb");
        let wal = dir.path().join("result.duckdb.wal");
        std::fs::write(&wal, b"pending changes")?;
        for overwrite in [false, true] {
            let err = publish_empty_database(&db, overwrite).unwrap_err();
            assert!(err.to_string().contains("result.duckdb.wal"));
            assert!(!db.try_exists()?);
            assert_eq!(std::fs::read(&wal)?, b"pending changes");
        }
        std::fs::write(&db, b"original database")?;
        let err = publish_empty_database(&db, true).unwrap_err();
        assert!(err.to_string().contains("result.duckdb.wal"));
        assert_eq!(std::fs::read(&db)?, b"original database");
        assert_eq!(std::fs::read(&wal)?, b"pending changes");
        Ok(())
    }

    #[test]
    fn persist_database_refuses_active_writer_without_wal() -> Result<()> {
        const PROBE: &str = "PLEXOS2DUCKDB_TEST_WRITER_PROBE";
        if let Some(db) = std::env::var_os(PROBE) {
            let err =
                SolutionDataset::lock_existing_destination(std::path::Path::new(&db)).unwrap_err();
            assert!(err.to_string().contains("cannot lock"));
            return Ok(());
        }

        let (_dir, db) = build_small_database()?;
        let writer = duckdb::Connection::open(&db)?;
        assert!(!db.with_extension("duckdb.wal").try_exists()?);
        let err = publish_empty_database(&db, true).unwrap_err();
        assert!(err.to_string().contains("cannot lock"));

        // A separate process must still see DuckDB's lock after our local probe.
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "tests::persist_database_refuses_active_writer_without_wal",
            ])
            .env(PROBE, &db)
            .status()?;
        assert!(status.success());
        drop(writer);
        assert_small_database(&db)
    }

    #[test]
    fn persist_database_force_replaces_closed_database() -> Result<()> {
        let (_dir, db) = build_small_database()?;
        assert!(publish_empty_database(&db, false).is_err());
        assert_small_database(&db)?;
        publish_empty_database(&db, true)?;
        let con = duckdb::Connection::open(&db)?;
        let count: i64 = con.query_row(
            "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'numbers'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(count, 0);
        Ok(())
    }

    #[test]
    fn file_period_data_writes_directly_with_one_thread() -> Result<()> {
        let (_output_dir, db_path) = write_file_period_data_database(1)?;
        assert_file_period_data(&db_path)
    }

    #[test]
    fn file_period_data_writes_directly_with_four_threads() -> Result<()> {
        let (_output_dir, db_path) = write_file_period_data_database(4)?;
        assert_file_period_data(&db_path)
    }

    #[test]
    fn read_zip_archive_falls_back_to_unicode_xml_name() -> Result<()> {
        let temp_dir = tempfile::TempDir::new()?;
        let zip_path = temp_dir.path().join("solution.zip");
        let zip_file = std::fs::File::create(&zip_path)?;
        let mut zip_writer = zip::ZipWriter::new(zip_file);
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);

        zip_writer.start_file("Model Café Solution.xml", options)?;
        zip_writer.write_all(b"<SolutionDataset />")?;
        zip_writer.start_file("t_data_0.BIN", options)?;
        let expected = 12.5_f64.to_le_bytes();
        zip_writer.write_all(&expected)?;
        zip_writer.finish()?;

        let (mut source, period_data) =
            SolutionDataset::read_zip_archive(&zip_path, "absent", &mut None)?;
        let mut xml_content = String::new();
        source
            .archive
            .by_index(source.index)?
            .read_to_string(&mut xml_content)?;
        assert_eq!(xml_content, "<SolutionDataset />");
        let data = period_data
            .get(&0)
            .ok_or_else(|| eyre!("expected period data for digit 0"))?;
        let mut actual = [0u8; 8];
        data.read_exact_at(0, &mut actual)?;
        assert_eq!(actual, expected);
        Ok(())
    }

    #[test]
    fn read_zip_archive_records_deflated_bin_entries_without_materializing() -> Result<()> {
        let temp_dir = tempfile::TempDir::new()?;
        let zip_path = temp_dir.path().join("Model_Base_Solution.zip");

        let zip_file = std::fs::File::create(&zip_path)?;
        let mut zip_writer = zip::ZipWriter::new(zip_file);
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);

        zip_writer.start_file("Model Base Solution.xml", options)?;
        zip_writer.write_all(b"<SolutionDataset />")?;

        zip_writer.start_file("t_data_0.BIN", options)?;
        let expected = [1.25_f64, 2.5_f64];
        for value in expected {
            zip_writer.write_all(&value.to_le_bytes())?;
        }
        zip_writer.finish()?;

        let (_xml_content, period_data) =
            SolutionDataset::read_zip_archive(&zip_path, "", &mut None)?;
        let data = period_data
            .get(&0)
            .ok_or_else(|| eyre!("expected period data for digit 0"))?;

        match data {
            PeriodData::CompressedZipEntry(_) => {},
            _ => return Err(eyre!("expected deflated ZIP period data metadata")),
        }

        Ok(())
    }

    #[test]
    fn materializes_only_compressed_period_data_used_by_plans() -> Result<()> {
        let temp_dir = tempfile::TempDir::new()?;
        let zip_path = temp_dir.path().join("Model_Base_Solution.zip");

        let zip_file = std::fs::File::create(&zip_path)?;
        let mut zip_writer = zip::ZipWriter::new(zip_file);
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);

        zip_writer.start_file("Model Base Solution.xml", options)?;
        zip_writer.write_all(b"<SolutionDataset />")?;

        zip_writer.start_file("t_data_0.BIN", options)?;
        for value in [1.25_f64, 2.5_f64] {
            zip_writer.write_all(&value.to_le_bytes())?;
        }

        zip_writer.start_file("t_data_1.BIN", options)?;
        let expected = [10.0_f64, 20.0_f64];
        for value in expected {
            zip_writer.write_all(&value.to_le_bytes())?;
        }
        zip_writer.finish()?;

        let (_xml_content, period_data) =
            SolutionDataset::read_zip_archive(&zip_path, "", &mut None)?;
        let key_index = vec![KeyIndex {
            key_id: 10,
            period_type_id: 1,
            length: 2,
            position: 0,
            period_offset: 0,
        }];
        let dataset = SolutionDataset {
            key_index,
            period_data,
            ..Default::default()
        };
        let plans = vec![DataTableWritePlan {
            table_name: "selected_table".to_string(),
            index_ids: vec![0],
            estimated_values: 2,
        }];
        let mut progress: Option<&mut dyn FnMut(DuckdbProgress)> = None;

        let materialized = dataset
            .prepare_period_data_for_plans(&plans, temp_dir.path(), &mut progress)?
            .ok_or_else(|| eyre!("expected selected compressed period data to be materialized"))?;

        assert!(
            materialized.get(0).is_none(),
            "unselected compressed period data should not be materialized"
        );
        let file = materialized
            .get(1)
            .ok_or_else(|| eyre!("selected compressed period data was not materialized"))?;

        let mut actual = [0u8; 16];
        SolutionDataset::read_exact_at(file, 0, &mut actual)?;

        let first = f64::from_le_bytes(actual[0..8].try_into().expect("slice length matches"));
        let second = f64::from_le_bytes(actual[8..16].try_into().expect("slice length matches"));

        assert_eq!(first, 10.0);
        assert_eq!(second, 20.0);
        Ok(())
    }

    #[test]
    fn read_zip_archive_uses_zip_offsets_for_stored_bin_entries() -> Result<()> {
        let temp_dir = tempfile::TempDir::new()?;
        let zip_path = temp_dir.path().join("Model_Base_Solution.zip");
        let value_count = 300_000usize;
        let mut expected = Vec::with_capacity(value_count * 8);

        let zip_file = std::fs::File::create(&zip_path)?;
        let mut zip_writer = zip::ZipWriter::new(zip_file);
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);

        zip_writer.start_file("Model Base Solution.xml", options)?;
        zip_writer.write_all(b"<SolutionDataset />")?;

        zip_writer.start_file("t_data_0.BIN", options)?;
        let mut state = 0x1234_5678_9abc_def0u64;
        for _ in 0..value_count {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let value = f64::from_bits(state);
            let bytes = value.to_le_bytes();
            expected.extend_from_slice(&bytes);
            zip_writer.write_all(&bytes)?;
        }
        zip_writer.finish()?;

        let (_xml_content, period_data) =
            SolutionDataset::read_zip_archive(&zip_path, "", &mut None)?;
        let data = period_data
            .get(&0)
            .ok_or_else(|| eyre!("expected period data for digit 0"))?;
        match data {
            PeriodData::ZipEntry(_) => {},
            _ => return Err(eyre!("expected stored ZIP period data metadata")),
        }

        for offset in [0usize, 8 * 123, 8 * 4097 + 3, expected.len() - 19] {
            let mut actual = vec![0u8; 19];
            data.read_exact_at(offset as u64, &mut actual)?;
            assert_eq!(actual, expected[offset..offset + 19]);
        }

        Ok(())
    }

    #[test]
    fn stored_bin_checksum_is_checked_before_publishing_selected_results() -> Result<()> {
        use std::io::{Seek, SeekFrom};
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("solution.zip");
        let mut original = zip::ZipArchive::new(std::fs::File::open(
            "tests/data/plexos-solution-files/Model_Base_LT_Solution.zip",
        )?)?;
        let mut writer = zip::ZipWriter::new(std::fs::File::create(&path)?);
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        for i in 0..original.len() {
            let mut entry = original.by_index(i)?;
            writer.start_file(entry.name()?, options)?;
            std::io::copy(&mut entry, &mut writer)?;
        }
        drop(writer.finish()?);
        let offset = {
            let mut archive = zip::ZipArchive::new(std::fs::File::open(&path)?)?;
            archive.by_name("t_data_0.BIN")?.data_start().unwrap()
        };
        // Alter one value without changing offsets, lengths or the recorded CRC.
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut byte = [0u8];
        file.read_exact(&mut byte)?;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(&[byte[0] ^ 1])?;
        drop(file);

        let dataset = SolutionDataset::default().with_zip_file(&path)?;
        let db = temp.path().join("results.duckdb");
        // The intact daily BIN can still be used independently.
        dataset
            .to_duckdb(&db)
            .with_data_table_name_pattern(regex::Regex::new("^LT__Day__")?)
            .run()?;
        let original = std::fs::read(&db)?;
        for external in [false, true] {
            let mut builder = dataset.to_duckdb(&db).with_overwrite(true);
            if external {
                builder = builder.with_external_data_parquet_dir("exports");
            }
            let err = builder
                .run()
                .expect_err("corrupt BIN must prevent publication");
            assert!(err.to_string().contains("t_data_0.BIN"), "{err}");
            assert_eq!(std::fs::read(&db)?, original);
        }
        assert!(!temp.path().join("exports").exists());
        Ok(())
    }
}

fn xml_record_progress_label(tag: &str) -> Option<&'static str> {
    match tag {
        "t_attribute_data" => Some("Parsing attribute data"),
        "t_attribute" => Some("Parsing attributes"),
        "t_property" => Some("Parsing properties"),
        "t_band" => Some("Parsing bands"),
        "t_category" => Some("Parsing categories"),
        "t_class_group" => Some("Parsing class groups"),
        "t_class" => Some("Parsing classes"),
        "t_collection" => Some("Parsing collections"),
        "t_config" => Some("Parsing config"),
        "t_key_index" => Some("Parsing key indexes"),
        "t_key" => Some("Parsing keys"),
        "t_membership" => Some("Parsing memberships"),
        "t_model" => Some("Parsing models"),
        "t_object" => Some("Parsing objects"),
        "t_period_0" => Some("Parsing period intervals"),
        "t_period_1" => Some("Parsing period days"),
        "t_period_2" => Some("Parsing period weeks"),
        "t_period_3" => Some("Parsing period months"),
        "t_period_4" => Some("Parsing period years"),
        "t_period_6" => Some("Parsing period hours"),
        "t_period_7" => Some("Parsing period quarters"),
        "t_phase_1" => Some("Parsing phase LT"),
        "t_phase_2" => Some("Parsing phase PASA"),
        "t_phase_3" => Some("Parsing phase MT"),
        "t_phase_4" => Some("Parsing phase ST"),
        "t_sample" => Some("Parsing samples"),
        "t_sample_weight" => Some("Parsing sample weights"),
        "t_timeslice" => Some("Parsing timeslices"),
        "t_unit" => Some("Parsing units"),
        "t_memo_object" => Some("Parsing memo objects"),
        "t_custom_column" => Some("Parsing custom columns"),
        _ => None,
    }
}

fn sort_index_map_if_needed<K: Ord, V, S>(map: &mut indexmap::IndexMap<K, V, S>) {
    if !map.keys().is_sorted() {
        map.sort_keys();
    }
}

fn parse_element_text<T: std::str::FromStr>(node: &Node) -> Result<T>
where
    T::Err: std::fmt::Debug,
{
    let tag_name = node.tag_name();
    let tag_name = tag_name.name();
    let value = node
        .text()
        .ok_or_else(|| eyre!("Missing text for {} element: {:?}", tag_name, node))?;

    value
        .parse::<T>()
        .map_err(|_| eyre!("Invalid value for {}: {:?}", tag_name, node))
}

fn required_xml_field<T>(value: Option<T>, tag_name: &str, node: &Node) -> Result<T> {
    value.ok_or_else(|| eyre!("Missing {} element: {:?}", tag_name, node))
}

/// Helper function to get text from a child element, returns any type T that implements FromStr
fn get_child<T: std::str::FromStr>(node: &Node, tag_name: &str) -> Result<T>
where
    T::Err: std::fmt::Debug,
{
    let value = node
        .children()
        .find(|n| n.has_tag_name(tag_name))
        .and_then(|n| n.text())
        .ok_or_else(|| eyre!("Missing {} element: {:?}", tag_name, node))?;

    value
        .parse::<T>()
        .map_err(|_| eyre!("Invalid value for {}: {:?}", tag_name, node))
}

fn get_period_datetime(node: &Node, field: &str) -> Result<chrono::DateTime<chrono::Utc>> {
    let input: String = get_child(node, field)?;
    if let Ok(datetime) = chrono::DateTime::parse_from_rfc3339(&input) {
        return Ok(datetime.with_timezone(&chrono::Utc));
    }

    // PLEXOS also writes day-first timestamps without offsets. Keep the existing UTC convention
    // for both offset-free formats without guessing a locale or using the machine's time zone.
    let datetime = chrono::NaiveDateTime::parse_from_str(&input, "%Y-%m-%dT%H:%M:%S")
        .or_else(|_| chrono::NaiveDateTime::parse_from_str(&input, "%d/%m/%Y %H:%M:%S"))
        .map_err(|_| {
            eyre!(
                "Invalid PLEXOS datetime in {}.{field}: {input:?}",
                node.tag_name().name()
            )
        })?;
    Ok(datetime.and_utc())
}
