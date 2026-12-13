//! Stream solution XML records into the in-memory dataset.

use std::io::BufRead;

use color_eyre::{Result, eyre::eyre};
use quick_xml::{
    Reader,
    events::{BytesStart, Event},
};
use roxmltree::Node;

use super::{
    Attribute, AttributeData, Category, Class, ClassGroup, Collection, CustomColumn, Key, KeyIndex,
    Membership, MemoObject, Model, Object, Period0, Period1, Period2, Period3, Period4, Period6,
    Period7, PeriodType, Phase, Property, Sample, SampleWeight, SolutionDataset, Timeslice, Unit,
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

fn read_batches(source: impl BufRead, mut emit: impl FnMut(Vec<u8>) -> Result<()>) -> Result<()> {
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

impl SolutionDataset {
    pub(super) fn with_xml_reader_impl(
        mut self,
        reader: impl std::io::BufRead + Send,
        mut report: Option<&mut dyn FnMut(&str)>,
    ) -> Result<Self> {
        Self::report_progress(&mut report, "Parsing XML document");
        self.initialize_xml_record_maps();

        let mut last_tag = None;
        read_records(reader, |record_node| {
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

    pub(super) fn initialize_xml_record_maps(&mut self) {
        for name in [
            "interval", "day", "week", "month", "year", "hour", "quarter",
        ] {
            self.period.entry(name.to_string()).or_default();
        }
    }

    pub(super) fn parse_xml_record(&mut self, tag: &str, record_node: &Node) -> Result<()> {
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

    pub(super) fn sort_xml_records(&mut self) {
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

        let object = Object {
            class_id,
            name,
            category_id,
            index,
            object_id,
            show,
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
        // Required by the schema; validated but not exported.
        get_child::<i64>(attribute_node, "enum_id")?;
        let name = get_child(attribute_node, "name")?;
        let description = get_child(attribute_node, "description")?;
        let lang_id = get_child(attribute_node, "lang_id")?;

        let attribute = Attribute {
            attribute_id,
            class_id,
            name,
            description,
            lang_id,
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
        // Required by the schema; validated but not exported.
        get_child::<i64>(class_node, "lang_id")?;

        let class = Class {
            class_id,
            name,
            class_group_id,
        };
        self.class.insert(class.class_id, class);
        Ok(())
    }

    fn parse_class_group(&mut self, class_group_node: &Node) -> Result<()> {
        let class_group_id = get_child(class_group_node, "class_group_id")?;
        let name = get_child(class_group_node, "name")?;
        // Required by the schema; validated but not exported.
        get_child::<i64>(class_group_node, "lang_id")?;

        let class_group = ClassGroup {
            class_group_id,
            name,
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
        // Required by the schema; validated but not exported.
        for field in ["hour_id", "day_id", "week_id", "month_id", "fiscal_year_id"] {
            get_child::<i64>(period_node, field)?;
        }
        let datetime = get_period_datetime(period_node, "datetime")?;
        get_child::<i64>(period_node, "period_of_day")?;

        let period = Period0 {
            interval_id,
            datetime,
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
        // Required by the schema; validated but not exported.
        for field in ["week_id", "month_id", "fiscal_year_id"] {
            get_child::<i64>(period_node, field)?;
        }
        let period = Period1 { day_id, date };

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
