//! Stream solution XML records into the in-memory dataset.

use std::io::BufRead;

use color_eyre::{Result, eyre::eyre};
use quick_xml::{
    Reader,
    events::{BytesStart, Event},
};
use roxmltree::Node;

use super::{Phase, SolutionDataset};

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

// Parameter XML has a different root and is optional. Keep decoding lazy so
// a metadata-only summary doesn't have to parse the parameter document.
pub(crate) fn read_plexos_parameters(
    xml: &str,
    mut visit: impl FnMut([Option<&str>; 4]) -> Result<()>,
) -> Result<()> {
    let document = roxmltree::Document::parse(xml)
        .map_err(|error| eyre!("Failed to parse PLEXOS_Param.xml: {error}"))?;
    let root = document.root_element();
    if root.tag_name().name() != "UndocumentedParam" {
        return Err(eyre!(
            "Expected an UndocumentedParam root in PLEXOS_Param.xml"
        ));
    }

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
        visit(values)?;
    }
    Ok(())
}

fn is_solution_root(start: &BytesStart<'_>) -> bool {
    start.local_name().as_ref() == "SolutionDataset"
}

pub(super) fn has_solution_root(source: impl BufRead) -> Result<bool> {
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

pub(super) fn read_records(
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

    fn parse_config(&mut self, config_node: &Node) -> Result<()> {
        let element = get_child(config_node, "element")?;
        let value = get_child(config_node, "value").ok();

        self.config.insert(element, value);
        Ok(())
    }
}

pub(super) fn xml_record_progress_label(tag: &str) -> Option<&'static str> {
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

pub(super) fn parse_element_text<T: std::str::FromStr>(node: &Node) -> Result<T>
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

pub(super) fn required_xml_field<T>(value: Option<T>, tag_name: &str, node: &Node) -> Result<T> {
    value.ok_or_else(|| eyre!("Missing {} element: {:?}", tag_name, node))
}

/// Helper function to get text from a child element, returns any type T that implements FromStr
pub(super) fn get_child<T: std::str::FromStr>(node: &Node, tag_name: &str) -> Result<T>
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
