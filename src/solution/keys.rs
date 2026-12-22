//! Result keys and the location of their values in the BIN files.

use color_eyre::{Result, eyre::eyre};
use roxmltree::Node;

use super::{
    SolutionDataset,
    xml::{parse_element_text, required_xml_field},
};

#[derive(Debug, Default, Clone)]
pub(crate) struct Key {
    pub(crate) key_id: i64,
    pub(crate) phase_id: i64,
    // period_type_id is 1 for summary keys and 0 for non-summary keys
    // renamed to is_summary for clarity
    pub(crate) is_summary: bool,
    pub(crate) band_id: i64,
    pub(crate) membership_id: i64,
    pub(crate) model_id: i64,
    pub(crate) property_id: i64,
    pub(crate) sample_id: i64,
    pub(crate) timeslice_id: i64,
}

pub(crate) type PeriodTypeId = i64;
pub(crate) type KeyId = i64;

#[derive(Debug, Default, Clone)]
pub(crate) struct KeyIndex {
    pub(crate) key_id: KeyId,                // key_id
    pub(crate) period_type_id: PeriodTypeId, // period_type_id
    pub(crate) length: u64,                  // in 8-byte (64-bit float) increments
    pub(crate) position: u64,                // bytes from binary file start
    pub(crate) period_offset: i64,           // temporal data offset (if any) in stored times
}

impl SolutionDataset {
    pub(super) fn parse_key(&mut self, key_node: &Node) -> Result<()> {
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

    pub(super) fn parse_key_index(&mut self, key_index_node: &Node) -> Result<()> {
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

    pub(crate) fn key(&self, key_id: i64) -> Result<&Key> {
        self.key
            .get(&key_id)
            .ok_or_else(|| eyre!("Key with {} not found", key_id))
    }

    pub(crate) fn key_index(&self, index_id: usize) -> Result<&KeyIndex> {
        self.key_index
            .get(index_id)
            .ok_or_else(|| eyre!("Key index not found at position {index_id}"))
    }
}
