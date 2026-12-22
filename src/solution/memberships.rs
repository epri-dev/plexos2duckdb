//! Collections and the parent-child memberships that belong to them.

use color_eyre::{Result, eyre::eyre};
use roxmltree::Node;

use super::{SolutionDataset, xml::get_child};

#[derive(Debug, Default, Clone, Hash, PartialEq, Eq)]
pub(crate) struct Collection {
    pub(crate) collection_id: i64,
    pub(crate) name: String,
    lang_id: i64,
    pub(crate) complement_name: Option<String>,
    pub(crate) parent_class_id: i64,
    pub(crate) child_class_id: i64,
    // additional metadata
    n_members: usize,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Membership {
    pub(crate) membership_id: i64,
    pub(crate) parent_class_id: i64,
    pub(crate) child_class_id: i64,
    pub(crate) collection_id: i64,
    pub(crate) parent_object_id: i64,
    pub(crate) child_object_id: i64,
    // additional metadata
    collection_idx: usize,
}

impl SolutionDataset {
    pub(super) fn parse_collection(&mut self, collection_node: &Node) -> Result<()> {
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

    pub(super) fn parse_membership(&mut self, membership_node: &Node) -> Result<()> {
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

    pub(super) fn update_collection_membership_count(&mut self) -> Result<()> {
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

    pub(super) fn collection(&self, collection_id: i64) -> Result<&Collection> {
        self.collection
            .get(&collection_id)
            .ok_or_else(|| eyre!("Collection not found for {collection_id}"))
    }

    pub(super) fn membership(&self, membership_id: i64) -> Result<&Membership> {
        self.membership
            .get(&membership_id)
            .ok_or_else(|| eyre!("Membership not found for {membership_id}"))
    }

    pub(crate) fn collection_name(&self, collection_id: i64) -> Result<String> {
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

    pub(crate) fn is_object(&self, collection_id: i64) -> Result<bool> {
        let collection = self.collection(collection_id)?;
        let class = self.class(collection.parent_class_id)?;
        Ok(class.name == "System")
    }
}
