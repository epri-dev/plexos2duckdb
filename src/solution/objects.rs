//! Models, classes, and objects, with the attribute and memo values attached to objects.

use color_eyre::{Result, eyre::eyre};
use roxmltree::Node;

use super::{
    SolutionDataset,
    xml::{get_child, parse_element_text},
};

#[derive(Debug, Default, Clone)]
pub(crate) struct Model {
    pub(crate) model_id: i64,
    pub(crate) name: String,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct ClassGroup {
    pub(crate) class_group_id: i64,
    pub(crate) name: String,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Class {
    pub(crate) class_id: i64,
    pub(crate) name: String,
    pub(crate) class_group_id: i64,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Category {
    pub(crate) category_id: i64,
    pub(crate) name: String,
    pub(crate) rank: i64,
    pub(crate) class_id: i64,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Object {
    pub(crate) object_id: i64,
    pub(crate) name: String,
    pub(crate) index: i64,
    pub(crate) show: bool,
    pub(crate) class_id: i64,
    pub(crate) category_id: i64,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Attribute {
    pub(crate) attribute_id: i64,
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) lang_id: i64,
    pub(crate) class_id: i64,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct AttributeData {
    pub(crate) object_id: Option<i64>,
    pub(crate) attribute_id: i64,
    pub(crate) value: f64,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct CustomColumn {
    pub(crate) column_id: i64,
    pub(crate) name: String,
    pub(crate) position: i64,
    pub(crate) class_id: i64,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct MemoObject {
    pub(crate) value: String,
    pub(crate) column_id: i64,
    pub(crate) object_id: i64,
}

impl SolutionDataset {
    pub(super) fn parse_model(&mut self, model_node: &Node) -> Result<()> {
        let model_id = get_child(model_node, "model_id")?;
        let name = get_child(model_node, "name")?;

        let model = Model { model_id, name };
        self.model.insert(model.model_id, model);
        Ok(())
    }

    pub(super) fn parse_class_group(&mut self, class_group_node: &Node) -> Result<()> {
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

    pub(super) fn parse_class(&mut self, class_node: &Node) -> Result<()> {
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

    pub(super) fn parse_category(&mut self, category_node: &Node) -> Result<()> {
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

    pub(super) fn parse_object(&mut self, object_node: &Node) -> Result<()> {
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

    pub(super) fn parse_attribute(&mut self, attribute_node: &Node) -> Result<()> {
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

    pub(super) fn parse_attribute_data(&mut self, attribute_node: &Node) -> Result<()> {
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

    pub(super) fn parse_custom_column(&mut self, custom_column_node: &Node) -> Result<()> {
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

    pub(super) fn parse_memo_object(&mut self, memo_node: &Node) -> Result<()> {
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

    pub(crate) fn class(&self, class_id: i64) -> Result<&Class> {
        self.class
            .get(&class_id)
            .ok_or_else(|| eyre!("Class not found for {class_id}"))
    }

    pub(crate) fn category(&self, category_id: i64) -> Result<&Category> {
        self.category
            .get(&category_id)
            .ok_or_else(|| eyre!("Category not found for {category_id}"))
    }

    pub(crate) fn object(&self, object_id: i64) -> Result<&Object> {
        self.object
            .get(&object_id)
            .ok_or_else(|| eyre!("Object not found for {object_id}"))
    }
}
