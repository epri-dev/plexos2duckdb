//! Build the raw metadata tables.

use color_eyre::Result;

use crate::{
    solution::{self, SolutionDataset},
    utils,
};

pub(super) fn populate_table_config(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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

    for (element, value) in &dataset.config {
        appender.append_row([element.as_str(), value.as_deref().unwrap_or_default()])?;
    }

    appender.flush()?;

    Ok(())
}

pub(super) fn populate_table_plexos_parameters(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
) -> Result<()> {
    con.execute_batch(
        "CREATE TABLE raw.plexos_parameters (
                class_name VARCHAR,
                object_name VARCHAR,
                attribute_name VARCHAR,
                value VARCHAR
            );",
    )?;

    let Some(xml) = dataset.plexos_param_xml.as_deref() else {
        return Ok(());
    };
    let mut appender = con.appender_to_db("plexos_parameters", "raw")?;
    solution::read_plexos_parameters(xml, |values| {
        appender.append_row(values)?;
        Ok(())
    })?;
    appender.flush()?;
    Ok(())
}

pub(super) fn populate_table_memberships(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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

    for membership in dataset.membership.values() {
        let child = dataset.object(membership.child_object_id)?;
        let parent = dataset.object(membership.parent_object_id)?;
        let child_category = dataset.category(child.category_id)?;
        let child_category_class = dataset.class(child_category.class_id)?;
        let child_class = dataset.class(membership.child_class_id)?;
        let parent_category = dataset.category(parent.category_id)?;
        let parent_category_class = dataset.class(parent_category.class_id)?;
        let parent_class = dataset.class(membership.parent_class_id)?;
        let collection_name = dataset.collection_name(membership.collection_id)?;
        let kind = if dataset.is_object(membership.collection_id)? {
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

pub(super) fn populate_table_collections(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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

    for collection in dataset.collection.values() {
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

pub(super) fn populate_table_classes(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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

    for class in dataset.class.values() {
        appender.append_row(duckdb::params![
            class.class_id,
            class.name,
            class.class_group_id
        ])?;
    }

    appender.flush()?;

    Ok(())
}

pub(super) fn populate_table_class_groups(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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

    for class_group in dataset.class_group.values() {
        appender.append_row(duckdb::params![
            class_group.class_group_id,
            class_group.name
        ])?;
    }

    appender.flush()?;

    Ok(())
}

pub(super) fn populate_table_categories(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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

    for category in dataset.category.values() {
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

pub(super) fn populate_table_bands(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
) -> Result<()> {
    con.execute_batch(
        "
              CREATE TABLE raw.bands (
                band_id BIGINT PRIMARY KEY,
              );
              ",
    )?;

    let mut appender = con.appender_to_db("bands", "raw")?;

    for band in dataset.band.values() {
        appender.append_row(duckdb::params![band])?;
    }

    appender.flush()?;

    Ok(())
}

pub(super) fn populate_table_models(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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

    for model in dataset.model.values() {
        appender.append_row(duckdb::params![model.model_id, model.name])?;
    }

    appender.flush()?;

    Ok(())
}

pub(super) fn populate_table_objects(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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

    for object in dataset.object.values() {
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

pub(super) fn populate_table_keys(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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

    for key in dataset.key.values() {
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

pub(crate) fn populate_table_key_indexes(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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

    for key_index in &dataset.key_index {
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

pub(super) fn populate_table_properties(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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
    for (_, property) in dataset.property.iter() {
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

pub(super) fn populate_table_timeslices(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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
    for (_, timeslice) in dataset.timeslice.iter() {
        appender.append_row(duckdb::params![timeslice.timeslice_id, timeslice.name])?;
    }
    appender.flush()?;

    Ok(())
}

pub(crate) fn populate_table_samples(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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
    for sample_weight in &dataset.sample_weight {
        let sample = dataset.sample(sample_weight.sample_id)?;
        appender.append_row(duckdb::params![
            sample.sample_id,
            sample.name,
            sample_weight.phase_id,
            sample_weight.weight
        ])?;
        weighted_samples.insert(sample.sample_id);
    }
    for sample in dataset.sample.values() {
        if !weighted_samples.contains(&sample.sample_id) {
            appender.append_row(duckdb::params![sample.sample_id, sample.name, 0, 0.0])?;
        }
    }
    appender.flush()?;

    Ok(())
}

pub(super) fn populate_table_units(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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
    for (_, unit) in dataset.unit.iter() {
        appender.append_row(duckdb::params![unit.id, unit.value, unit.lang_id])?;
    }
    appender.flush()?;

    Ok(())
}

pub(super) fn populate_table_memo_objects(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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
    for memo in &dataset.memo_object {
        appender.append_row(duckdb::params![memo.object_id, memo.column_id, memo.value])?;
    }
    appender.flush()?;

    Ok(())
}

pub(super) fn populate_table_custom_columns(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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
    for (_, column) in dataset.custom_column.iter() {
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

pub(crate) fn populate_table_attribute_data(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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
    for data in &dataset.attribute_data {
        appender.append_row(duckdb::params![
            data.object_id,
            data.attribute_id,
            data.value
        ])?;
    }
    appender.flush()?;

    Ok(())
}

pub(super) fn populate_table_attributes(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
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
    for (_, attribute) in dataset.attribute.iter() {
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

pub(super) fn populate_table_metadata(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
) -> Result<()> {
    con.execute_batch("CREATE TABLE main.plexos2duckdb (\n  key TEXT,\n  value TEXT\n);")?;

    let mut appender = con.appender("plexos2duckdb")?;
    appender.append_row(duckdb::params!["plexos2duckdb_version", utils::version()])?;
    appender.append_row(duckdb::params![
        "duckdb_file_created_at",
        chrono::Utc::now().to_string()
    ])?;
    appender.append_row(duckdb::params!["plexos_file", dataset.file.to_str()])?;
    appender.append_row(duckdb::params!["model_name", dataset.model_name()])?;

    if let Some(log) = dataset.simulation_log.as_ref() {
        appender.append_row(duckdb::params!["simulation_log", log])?;
    }
    if let Some(run_stats) = dataset.run_stats.as_ref() {
        appender.append_row(duckdb::params!["run_stats", run_stats])?;
    }
    if let Some(xml) = dataset.plexos_param_xml.as_ref() {
        appender.append_row(duckdb::params!["plexos_param_xml", xml])?;
    }
    appender.flush()?;
    Ok(())
}

pub(super) fn populate_table_timestamps_block(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
) -> Result<()> {
    for (name, rows) in dataset.timestamp_block.iter() {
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
