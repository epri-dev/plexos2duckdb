//! Samples and their weights in each phase.

use color_eyre::{Result, eyre::eyre};
use roxmltree::Node;

use super::{SolutionDataset, xml::get_child};

#[derive(Debug, Default, Clone)]
pub(crate) struct Sample {
    pub(crate) sample_id: i64,
    pub(crate) name: Option<String>,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct SampleWeight {
    pub(crate) sample_id: i64,
    pub(crate) phase_id: i64,
    pub(crate) weight: f64,
}

impl SolutionDataset {
    pub(super) fn parse_sample(&mut self, sample_node: &Node) -> Result<()> {
        let id = get_child(sample_node, "sample_id")?;
        let name = get_child(sample_node, "sample_name").ok();

        let sample = Sample {
            sample_id: id,
            name,
        };
        self.sample.insert(sample.sample_id, sample);
        Ok(())
    }

    pub(super) fn parse_sample_weight(&mut self, sample_weight_node: &Node) -> Result<()> {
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

    pub(crate) fn sample(&self, sample_id: i64) -> Result<&Sample> {
        self.sample
            .get(&sample_id)
            .ok_or_else(|| eyre!("Sample not found for {sample_id}"))
    }
}
