use color_eyre::{Result, eyre::eyre};

use super::{PeriodData, Phase, SolutionDataset};

pub(crate) const SERIES_CHUNK_VALUES: u64 = 262_144;

// A result group's identity uses PLEXOS IDs; names are a presentation choice.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub(crate) struct ResultGroupKey {
    pub(crate) phase: Phase,
    pub(crate) period_type_id: i64,
    pub(crate) collection_id: i64,
    pub(crate) property_id: i64,
    pub(crate) is_summary: bool,
}

// The CLI includes these fields in naming errors. Keep the diagnostic stable
// independently of the Rust type's internal name.
impl std::fmt::Display for ResultGroupKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataTableKey")
            .field("phase", &self.phase)
            .field("period_type_id", &self.period_type_id)
            .field("collection_id", &self.collection_id)
            .field("property_id", &self.property_id)
            .field("is_summary", &self.is_summary)
            .finish()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ResultGroup {
    pub(crate) key: ResultGroupKey,
    pub(crate) name: String,
    pub(crate) report_path: [String; 5],
    pub(crate) parent_class_id: i64,
    pub(crate) parent_class: String,
    pub(crate) child_class_id: i64,
    pub(crate) child_class: String,
    pub(crate) collection: String,
    pub(crate) property: String,
    pub(crate) index_ids: Vec<usize>,
}

impl SolutionDataset {
    pub(super) fn update_data_tables(&mut self) -> Result<()> {
        let mut groups: indexmap::IndexMap<ResultGroupKey, Vec<usize>, ahash::RandomState> =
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
            let table_key = ResultGroupKey {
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
                return Err(eyre!("Empty result table name segment for {table_key}"));
            }
            let name = report_path.join("__");

            // DuckDB folds ASCII case even for quoted identifiers.
            if let Some(previous_key) = used_names.insert(name.to_ascii_lowercase(), table_key) {
                return Err(eyre!(
                    "Result table name '{name}' is ambiguous: {previous_key} and {table_key}"
                ));
            }

            let index_id = index_ids
                .last()
                .ok_or_else(|| eyre!("No key indexes for {name}"))?;
            // A property can have both units. Validate the one the report uses for this key.
            let unit_id = if table_key.is_summary {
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
            data_tables.push(ResultGroup {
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

    pub(crate) fn data_series(&self, index_id: usize, period: i64) -> Result<ResultSeries> {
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
        Ok(ResultSeries {
            key_id,
            sample_id: key.sample_id,
            band_id: key.band_id,
            membership_id: key.membership_id,
            position: ki.position,
            value_count: ki.length,
            period_offset: ki.period_offset,
        })
    }
}

// Output formats share the same checked slice and one-based block IDs.
pub(crate) struct ResultSeries {
    pub(crate) key_id: i64,
    pub(crate) sample_id: i64,
    pub(crate) band_id: i64,
    pub(crate) membership_id: i64,
    position: u64,
    pub(crate) value_count: u64,
    period_offset: i64,
}

impl ResultSeries {
    pub(crate) fn read_chunk(
        &self,
        source: &PeriodData,
        start: u64,
        buffer: &mut Vec<u8>,
    ) -> Result<usize> {
        // Keep BIN reads large even for consumers that request only a few rows at a time.
        let count = (self.value_count - start).min(SERIES_CHUNK_VALUES);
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

    pub(crate) fn first_block(&self, start: u64) -> i64 {
        // PLEXOS block IDs are one-based. data_series checked the last block.
        self.period_offset + start as i64 + 1
    }

    pub(crate) fn values(bytes: &[u8]) -> impl ExactSizeIterator<Item = f64> {
        let (values, remainder) = bytes.as_chunks::<8>();
        debug_assert!(remainder.is_empty());
        values.iter().copied().map(f64::from_le_bytes)
    }
}
