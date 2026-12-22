use color_eyre::{Result, eyre::eyre};

use crate::utils;

mod archive;
mod chronology;
mod keys;
mod memberships;
mod objects;
mod period_data;
mod properties;
mod results;
mod samples;
mod xml;

pub(crate) use chronology::Phase;
use chronology::{PeriodType, Timeslice};
pub(crate) use keys::{Key, KeyIndex};
use memberships::{Collection, Membership};
use objects::{
    Attribute, AttributeData, Category, Class, ClassGroup, CustomColumn, MemoObject, Model, Object,
};
use properties::{Band, Property, Unit};
use samples::{Sample, SampleWeight};

pub(crate) use period_data::{MaterializedPeriodDataFiles, PeriodData};
pub(crate) use results::{ResultGroup, ResultSeries, SERIES_CHUNK_VALUES};
pub(crate) use xml::read_plexos_parameters;

#[cfg(test)]
pub(crate) use results::ResultGroupKey;

/// Container for all PLEXOS solution data
#[derive(Debug, Default)]
pub struct SolutionDataset {
    pub(crate) file: std::path::PathBuf,
    model_name_override: String,
    pub(crate) attribute_data: Vec<AttributeData>,
    pub(crate) attribute: indexmap::IndexMap<i64, Attribute>,
    pub(crate) band: indexmap::IndexMap<i64, Band>,
    pub(crate) category: indexmap::IndexMap<i64, Category>,
    pub(crate) class_group: indexmap::IndexMap<i64, ClassGroup>,
    pub(crate) class: indexmap::IndexMap<i64, Class>,
    pub(crate) collection: indexmap::IndexMap<i64, Collection>,
    pub(crate) membership: indexmap::IndexMap<i64, Membership>,
    pub(crate) config: indexmap::IndexMap<String, Option<String>>,
    pub(crate) key_index: Vec<KeyIndex>,
    pub(crate) key: indexmap::IndexMap<i64, Key, ahash::RandomState>,
    pub(crate) model: indexmap::IndexMap<i64, Model>,
    pub(crate) object: indexmap::IndexMap<i64, Object>,
    period: std::collections::HashMap<String, indexmap::IndexMap<i64, PeriodType>>,
    pub(crate) property: indexmap::IndexMap<i64, Property>,
    // interval_id -> period_id, for each phase that has records
    phase: std::collections::BTreeMap<Phase, indexmap::IndexMap<i64, i64>>,
    pub(crate) sample: indexmap::IndexMap<i64, Sample>,
    pub(crate) sample_weight: Vec<SampleWeight>,
    pub(crate) timeslice: indexmap::IndexMap<i64, Timeslice>,
    pub(crate) unit: indexmap::IndexMap<i64, Unit>,
    pub(crate) memo_object: Vec<MemoObject>,
    pub(crate) custom_column: indexmap::IndexMap<i64, CustomColumn>,
    period_data: indexmap::IndexMap<i64, PeriodData>,
    pub(crate) simulation_log: Option<String>,
    pub(crate) run_stats: Option<String>,
    pub(crate) plexos_param_xml: Option<String>,
    // calculated fields
    // (block_id, datetime) rows per "{phase}__{period}" block, ordered so DDL order is stable
    pub(crate) timestamp_block:
        std::collections::BTreeMap<String, Vec<(i64, chrono::DateTime<chrono::Utc>)>>,
    pub(crate) data_tables: Vec<ResultGroup>,
    table_units_mapping: std::collections::HashMap<String, (String, i64)>,
    // Files this dataset was read from; the DuckDB output must never replace one of them.
    source_files: Vec<utils::FileIdentity>,
}

impl SolutionDataset {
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
                if let Some(label) = xml::xml_record_progress_label(tag) {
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

    pub(crate) fn ensure_output_is_not_source(&self, db_path: &std::path::Path) -> Result<()> {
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
#[path = "../../tests/unit/solution_dataset.rs"]
mod solution_dataset_tests;
