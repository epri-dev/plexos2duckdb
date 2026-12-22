//! Reported properties, with their units and bands.

use color_eyre::{Result, eyre::eyre};
use roxmltree::Node;

use super::{SolutionDataset, xml::get_child};

#[derive(Debug, Default, Clone)]
pub(crate) struct Unit {
    pub(crate) id: i64,
    pub(crate) value: String,
    pub(crate) lang_id: i64,
}

pub(crate) type Band = i64;

#[derive(Debug, Default, Clone, Hash, PartialEq, Eq)]
pub(crate) struct Property {
    pub(crate) property_id: i64,
    pub(crate) name: String,
    pub(crate) summary_name: String,
    lang_id: i64,
    pub(crate) enum_id: i64,
    pub(crate) is_multi_band: bool,
    pub(crate) is_period: bool,
    pub(crate) is_summary: bool,
    pub(crate) unit_id: i64,
    pub(crate) summary_unit_id: i64,
    pub(crate) collection_id: i64,
    // additional metadata
    band_id: i64,
}

impl Property {
    pub(super) fn property_name(&self) -> &str {
        &self.name
    }

    pub(super) fn summary_name(&self) -> &str {
        if self.is_summary {
            &self.summary_name
        } else {
            &self.name
        }
    }
}

impl SolutionDataset {
    pub(super) fn parse_unit(&mut self, unit_node: &Node) -> Result<()> {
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

    pub(super) fn parse_band(&mut self, band_node: &Node) -> Result<()> {
        let band_id = get_child(band_node, "band_id")?;
        self.band.insert(band_id, band_id);
        Ok(())
    }

    pub(super) fn parse_property(&mut self, property_node: &Node) -> Result<()> {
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

    pub(super) fn update_property_band_id(&mut self) -> Result<()> {
        for (_, key) in self.key.iter() {
            let property_id = key.property_id;
            let band_id = key.band_id;
            if let Some(p) = self.property.get_mut(&property_id) {
                p.band_id = (p.band_id).max(band_id);
            }
        }
        Ok(())
    }

    pub(super) fn property(&self, property_id: i64) -> Result<&Property> {
        self.property
            .get(&property_id)
            .ok_or_else(|| eyre!("Property not found for {property_id}"))
    }

    pub(crate) fn unit(&self, unit_id: i64) -> Result<&Unit> {
        self.unit
            .get(&unit_id)
            .ok_or_else(|| eyre!("Unit not found for {unit_id}"))
    }
}
