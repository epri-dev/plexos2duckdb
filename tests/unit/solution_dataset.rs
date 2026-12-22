use super::*;
use crate::{database, validate_duckdb_output_path};
use std::io::{Read as _, Write as _};

#[test]
fn extracted_xml_only_fills_missing_referenced_periods() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mut archive = zip::ZipArchive::new(std::fs::File::open(
        "tests/data/plexos-solution-files/Model_Base_Solution.zip",
    )?)?;
    let xml = temp.path().join("Model Base Solution.xml");
    std::io::copy(
        &mut archive.by_name("Model Base Solution.xml")?,
        &mut std::fs::File::create(&xml)?,
    )?;
    std::fs::write(temp.path().join("unrelated.BIN"), [9])?;
    std::fs::write(temp.path().join("t_data_4.BIN"), [4])?;
    let summary = SolutionDataset::default().with_xml_file(&xml)?;
    assert!(summary.period_data.is_empty());

    std::fs::write(temp.path().join("t_data_0.BIN"), [0])?;
    std::fs::write(temp.path().join("t_data_1.BIN"), [1])?;
    let mut explicit = tempfile::tempfile()?;
    explicit.write_all(&[7])?;
    let dataset = SolutionDataset::default()
        .with_period_data([(0, explicit)].into_iter().collect())
        .with_xml_file(&xml)?;
    assert_eq!(dataset.period_data.len(), 2);
    let sidecar = temp.path().join("t_data_1.BIN");
    assert_output_rejected_as_source(&dataset, &sidecar, &sidecar)?;
    for (id, expected) in [(0, 7), (1, 1)] {
        let mut byte = [0];
        dataset.period_data[&id].read_exact_at(0, &mut byte)?;
        assert_eq!(byte, [expected]);
    }
    Ok(())
}

#[test]
fn table_units_use_the_last_offset_and_validate_units() -> Result<()> {
    let mut dataset = SolutionDataset::default()
        .with_zip_file("tests/data/plexos-solution-files/Model_Base_LT_Solution.zip")?;
    let table = dataset
        .data_tables
        .iter()
        .filter(|table| table.index_ids.len() > 1)
        .min_by(|left, right| left.name.cmp(&right.name))
        .ok_or_else(|| eyre!("fixture needs a table with multiple keys"))?;
    let table_name = table.name.clone();
    let property_id = table.key.property_id;
    dataset.key_index = table
        .index_ids
        .iter()
        .map(|index| dataset.key_index[*index].clone())
        .collect();
    let unit_id = i64::MAX;
    assert!(
        dataset
            .unit
            .insert(
                unit_id,
                Unit {
                    id: unit_id,
                    value: "last-unit".to_owned(),
                    ..Default::default()
                }
            )
            .is_none()
    );
    let property = dataset
        .property
        .get_mut(&property_id)
        .expect("source property exists");
    property.unit_id = unit_id;
    property.summary_unit_id = unit_id;
    let final_offset = 17;
    dataset
        .key_index
        .last_mut()
        .expect("multiple indexes")
        .period_offset = final_offset;
    dataset.update_data_tables()?;
    assert_eq!(dataset.data_tables.len(), 1);
    assert_eq!(dataset.data_tables[0].name, table_name);
    assert_eq!(
        dataset.data_tables[0].index_ids,
        (0..dataset.key_index.len()).collect::<Vec<_>>()
    );
    assert_eq!(
        dataset.table_units_mapping.get(&table_name),
        Some(&("last-unit".to_owned(), final_offset))
    );

    assert!(dataset.unit.shift_remove(&unit_id).is_some());
    let expected_error = dataset
        .unit(unit_id)
        .expect_err("unit must be absent")
        .to_string();
    let error = dataset
        .update_data_tables()
        .expect_err("a missing unit must fail");
    assert_eq!(error.to_string(), expected_error);
    Ok(())
}

#[test]
fn shuffled_key_records_produce_the_same_mapping_and_missing_keys_fail() -> Result<()> {
    let path = std::path::Path::new("tests/data/plexos-solution-files/Model_Base_LT_Solution.zip");
    let (mut source, _) = SolutionDataset::read_zip_archive(path, "", &mut None)?;
    let mut text = String::new();
    source
        .archive
        .by_index(source.index)?
        .read_to_string(&mut text)?;
    let ordered = SolutionDataset::default().with_xml_string(&text)?;
    let doc = roxmltree::Document::parse(&text)?;
    let nodes = doc
        .root_element()
        .children()
        .filter(roxmltree::Node::is_element)
        .collect::<Vec<_>>();
    let mut key_nodes = nodes
        .iter()
        .copied()
        .filter(|node| node.tag_name().name() == "t_key")
        .collect::<Vec<_>>();
    let mut index_nodes = nodes
        .iter()
        .copied()
        .filter(|node| node.tag_name().name() == "t_key_index")
        .collect::<Vec<_>>();
    assert!(key_nodes.len() > 1 && index_nodes.len() > 1);
    let mut shuffled_text = String::with_capacity(text.len());
    let mut previous_end = 0;
    for node in nodes {
        shuffled_text.push_str(&text[previous_end..node.range().start]);
        let replacement = match node.tag_name().name() {
            "t_key" => key_nodes.pop().expect("one replacement per key"),
            "t_key_index" => index_nodes.pop().expect("one replacement per index"),
            _ => node,
        };
        shuffled_text.push_str(&text[replacement.range()]);
        previous_end = node.range().end;
    }
    shuffled_text.push_str(&text[previous_end..]);
    let mut shuffled = SolutionDataset::default().with_xml_string(&shuffled_text)?;
    assert_eq!(ordered.data_tables, shuffled.data_tables);
    assert_eq!(ordered.table_units_mapping, shuffled.table_units_mapping);
    let missing = shuffled.key_index[0].key_id;
    assert!(shuffled.key.shift_remove(&missing).is_some());
    let error = shuffled
        .update_data_tables()
        .expect_err("missing source key must fail");
    assert_eq!(error.to_string(), format!("Key with {missing} not found"));
    Ok(())
}

#[test]
fn repeated_ids_preserve_periods_objects_and_phases() -> Result<()> {
    let text = r#"<SolutionDataset>
        <t_key_index><key_id>21</key_id><period_type_id>1</period_type_id><position>0</position><length>2</length><period_offset>3</period_offset></t_key_index>
        <t_key_index><key_id>21</key_id><period_type_id>4</period_type_id><position>0</position><length>1</length><period_offset>0</period_offset></t_key_index>
        <t_attribute_data><object_id>1</object_id><attribute_id>5</attribute_id><value>10</value></t_attribute_data>
        <t_attribute_data><object_id>2</object_id><attribute_id>5</attribute_id><value>20</value></t_attribute_data>
        <t_attribute_data><attribute_id>5</attribute_id><value>30</value></t_attribute_data>
        <t_attribute_data><object_id/><attribute_id>6</attribute_id><value>40</value></t_attribute_data>
        <t_sample><sample_id>1</sample_id><sample_name>scenario</sample_name></t_sample>
        <t_sample_weight><sample_id>1</sample_id><phase_id>3</phase_id><value>0.25</value></t_sample_weight>
        <t_sample_weight><sample_id>1</sample_id><phase_id>4</phase_id><value>0.75</value></t_sample_weight>
    </SolutionDataset>"#;
    let mut dataset = SolutionDataset::default();
    xml::read_records(text.as_bytes(), |node| {
        dataset.parse_xml_record(node.tag_name().name(), &node)
    })?;
    dataset.sort_xml_records();
    assert_eq!(dataset.key_index.len(), 2);
    assert_eq!(dataset.attribute_data.len(), 4);
    assert_eq!(dataset.sample_weight.len(), 2);

    let mut con = duckdb::Connection::open_in_memory()?;
    con.execute_batch("CREATE SCHEMA raw;")?;
    database::populate_table_key_indexes(&dataset, &mut con)?;
    database::populate_table_attribute_data(&dataset, &mut con)?;
    database::populate_table_samples(&dataset, &mut con)?;
    let indexes = con.prepare("SELECT key_id, period_type_id, position, length, period_offset FROM raw.key_indexes ORDER BY period_type_id")?
        .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, u64>(2)?, row.get::<_, u64>(3)?, row.get::<_, i64>(4)?)))?
        .collect::<duckdb::Result<Vec<_>>>()?;
    assert_eq!(indexes, vec![(21, 1, 0, 2, 3), (21, 4, 0, 1, 0)]);
    let attributes = con.prepare("SELECT object_id, attribute_id, value::DOUBLE FROM raw.attribute_data ORDER BY value::DOUBLE")?
        .query_map([], |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, i64>(1)?, row.get::<_, f64>(2)?)))?
        .collect::<duckdb::Result<Vec<_>>>()?;
    assert_eq!(
        attributes,
        vec![
            (Some(1), 5, 10.0),
            (Some(2), 5, 20.0),
            (None, 5, 30.0),
            (None, 6, 40.0)
        ]
    );
    let weights = con.prepare("SELECT sample_id, sample_phase_id, sample_weight FROM raw.samples ORDER BY sample_phase_id")?
        .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, f64>(2)?)))?
        .collect::<duckdb::Result<Vec<_>>>()?;
    assert_eq!(weights, vec![(1, 3, 0.25), (1, 4, 0.75)]);
    Ok(())
}

#[test]
fn unstored_required_xml_fields_are_still_validated() -> Result<()> {
    let records = [
        (
            "t_class",
            "<class_id>1</class_id><name>System</name><class_group_id>1</class_group_id><lang_id>0</lang_id>",
            &["lang_id"][..],
        ),
        (
            "t_class_group",
            "<class_group_id>1</class_group_id><name>Group</name><lang_id>0</lang_id>",
            &["lang_id"],
        ),
        (
            "t_attribute",
            "<attribute_id>1</attribute_id><class_id>1</class_id><enum_id>2</enum_id><name>A</name><description>D</description><lang_id>0</lang_id>",
            &["enum_id"],
        ),
        (
            "t_period_0",
            "<interval_id>1</interval_id><hour_id>1</hour_id><day_id>1</day_id><week_id>1</week_id><month_id>1</month_id><fiscal_year_id>1</fiscal_year_id><datetime>2024-01-01T00:00:00</datetime><period_of_day>1</period_of_day>",
            &[
                "hour_id",
                "day_id",
                "week_id",
                "month_id",
                "fiscal_year_id",
                "period_of_day",
            ],
        ),
        (
            "t_period_1",
            "<day_id>1</day_id><date>2024-01-01T00:00:00</date><week_id>1</week_id><month_id>1</month_id><fiscal_year_id>1</fiscal_year_id>",
            &["week_id", "month_id", "fiscal_year_id"],
        ),
    ];
    let parse = |tag: &str, fields: &str| -> Result<()> {
        let text = format!("<SolutionDataset><{tag}>{fields}</{tag}></SolutionDataset>");
        let mut dataset = SolutionDataset::default();
        dataset.initialize_xml_record_maps();
        xml::read_records(text.as_bytes(), |node| {
            dataset.parse_xml_record(node.tag_name().name(), &node)
        })
    };
    for (tag, fields, validated) in records {
        parse(tag, fields)?;
        for field in validated {
            let element = fields
                .split_inclusive(&format!("</{field}>"))
                .next()
                .and_then(|prefix| prefix.rfind(&format!("<{field}>")).map(|i| &prefix[i..]))
                .expect("fixture contains each validated field");
            let missing = parse(tag, &fields.replace(element, ""))
                .expect_err("missing required field must fail")
                .to_string();
            assert!(
                missing.starts_with(&format!("Missing {field} element")),
                "{missing}"
            );
            let invalid = parse(
                tag,
                &fields.replace(element, &format!("<{field}>x</{field}>")),
            )
            .expect_err("non-integer required field must fail")
            .to_string();
            assert!(
                invalid.starts_with(&format!("Invalid value for {field}")),
                "{invalid}"
            );
        }
    }
    Ok(())
}

#[test]
fn repeated_key_reads_each_period_and_report_rows_are_not_duplicated() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let mut period_data = indexmap::IndexMap::new();
    for (period, values) in [(1, vec![10.0_f64, 20.0]), (4, vec![30.0])] {
        let path = temp_dir.path().join(format!("t_data_{period}.BIN"));
        let mut file = std::fs::File::create(&path)?;
        for value in values {
            file.write_all(&value.to_le_bytes())?;
        }
        drop(file);
        period_data.insert(period, std::fs::File::open(path)?);
    }
    let mut key = indexmap::IndexMap::with_hasher(ahash::RandomState::new());
    key.insert(
        21,
        Key {
            key_id: 21,
            phase_id: 4,
            is_summary: true,
            sample_id: 1,
            band_id: 2,
            membership_id: 3,
            property_id: 4,
            model_id: 1,
            timeslice_id: 0,
        },
    );
    let dataset = SolutionDataset {
        key,
        key_index: vec![
            KeyIndex {
                key_id: 21,
                period_type_id: 1,
                length: 2,
                position: 0,
                period_offset: 3,
            },
            KeyIndex {
                key_id: 21,
                period_type_id: 4,
                length: 1,
                position: 0,
                period_offset: 0,
            },
        ],
        sample: [(
            1,
            Sample {
                sample_id: 1,
                name: Some("scenario".to_owned()),
            },
        )]
        .into_iter()
        .collect(),
        sample_weight: vec![
            SampleWeight {
                sample_id: 1,
                phase_id: 3,
                weight: 0.25,
            },
            SampleWeight {
                sample_id: 1,
                phase_id: 4,
                weight: 0.75,
            },
        ],
        data_tables: [(1, "Day"), (4, "Year")]
            .into_iter()
            .enumerate()
            .map(|(index_id, (period_type_id, period))| {
                let (parent_class, collection, property) = ("System", "Fixture", "Metric");
                let report_path =
                    ["ST", period, parent_class, collection, property].map(str::to_owned);
                ResultGroup {
                    key: ResultGroupKey {
                        phase: Phase::ST,
                        period_type_id,
                        collection_id: 1,
                        property_id: 4,
                        is_summary: true,
                    },
                    name: report_path.join("__"),
                    report_path,
                    parent_class_id: 1,
                    parent_class: parent_class.to_owned(),
                    child_class_id: 2,
                    child_class: "Fixture".to_owned(),
                    collection: collection.to_owned(),
                    property: property.to_owned(),
                    index_ids: vec![index_id],
                }
            })
            .collect(),
        ..Default::default()
    }
    .with_period_data(period_data);
    let path = temp_dir.path().join("periods.duckdb");
    dataset.to_duckdb(&path).with_data_write_threads(2).run()?;
    let con = duckdb::Connection::open(path)?;
    for (table, expected) in [
        (
            "ST__Day__System__Fixture__Metric",
            vec![(4_i64, 10.0), (5, 20.0)],
        ),
        ("ST__Year__System__Fixture__Metric", vec![(1, 30.0)]),
    ] {
        let actual = con
            .prepare(&format!(
                "SELECT block_id, value FROM data.\"{table}\" ORDER BY block_id"
            ))?
            .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?)))?
            .collect::<duckdb::Result<Vec<_>>>()?;
        assert_eq!(actual, expected);
        let report = con
            .prepare(&format!(
                "SELECT sample_name, value FROM report.\"{table}\" ORDER BY value"
            ))?
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, f64>(1)?))
            })?
            .collect::<duckdb::Result<Vec<_>>>()?;
        assert_eq!(
            report,
            expected
                .into_iter()
                .map(|(_, value)| ("scenario".to_owned(), value))
                .collect::<Vec<_>>()
        );
    }
    Ok(())
}

#[test]
fn model_name_prefers_override_and_falls_back_for_ambiguous_sources() -> Result<()> {
    let xml = "<SolutionDataset><t_model><model_id>1</model_id><name>Actual</name></t_model></SolutionDataset>";
    let dataset = SolutionDataset::default()
        .with_model_name("Override".into())
        .with_xml_string(xml)?;
    assert_eq!(dataset.model_name(), "Override");

    let dataset = SolutionDataset::default().with_file("Model Fallback Solution.xml");
    assert_eq!(dataset.model_name(), "Fallback");
    let dataset = dataset.with_xml_string(
        "<SolutionDataset>
            <t_model><model_id>1</model_id><name>First</name></t_model>
            <t_model><model_id>2</model_id><name>Second</name></t_model>
        </SolutionDataset>",
    )?;
    assert_eq!(dataset.model_name(), "Fallback");
    Ok(())
}

#[test]
fn solution_xml_requires_the_document_root_for_strings_and_files() -> Result<()> {
    let error = SolutionDataset::default()
        .with_xml_string("<Other><SolutionDataset/></Other>")
        .expect_err("a nested SolutionDataset is not the document root");
    assert!(error.to_string().contains("SolutionDataset"));

    let temp_dir = tempfile::tempdir()?;
    let path = temp_dir.path().join("solution.xml");
    std::fs::write(&path, "<UndocumentedParam/>")?;
    let error = SolutionDataset::default()
        .with_xml_file(&path)
        .expect_err("an unrelated empty root must fail");
    assert!(error.to_string().contains("SolutionDataset"));
    std::fs::write(&path, "\u{feff}<s:SolutionDataset xmlns:s='urn:solution'/>")?;
    SolutionDataset::default().with_xml_file(&path)?;
    Ok(())
}

#[test]
fn read_zip_archive_falls_back_to_unicode_xml_name() -> Result<()> {
    let temp_dir = tempfile::TempDir::new()?;
    let zip_path = temp_dir.path().join("solution.zip");
    let zip_file = std::fs::File::create(&zip_path)?;
    let mut zip_writer = zip::ZipWriter::new(zip_file);
    let options =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);

    zip_writer.start_file("Model Café Solution.xml", options)?;
    zip_writer.write_all(b"<SolutionDataset />")?;
    zip_writer.start_file("t_data_0.BIN", options)?;
    let expected = 12.5_f64.to_le_bytes();
    zip_writer.write_all(&expected)?;
    zip_writer.finish()?;

    let (mut source, period_data) =
        SolutionDataset::read_zip_archive(&zip_path, "absent", &mut None)?;
    let mut xml_content = String::new();
    source
        .archive
        .by_index(source.index)?
        .read_to_string(&mut xml_content)?;
    assert_eq!(xml_content, "<SolutionDataset />");
    let data = period_data
        .get(&0)
        .ok_or_else(|| eyre!("expected period data for digit 0"))?;
    let mut actual = [0u8; 8];
    data.read_exact_at(0, &mut actual)?;
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
fn read_zip_archive_records_deflated_bin_entries_without_materializing() -> Result<()> {
    let temp_dir = tempfile::TempDir::new()?;
    let zip_path = temp_dir.path().join("Model_Base_Solution.zip");

    let zip_file = std::fs::File::create(&zip_path)?;
    let mut zip_writer = zip::ZipWriter::new(zip_file);
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);

    zip_writer.start_file("Model Base Solution.xml", options)?;
    zip_writer.write_all(b"<SolutionDataset />")?;

    zip_writer.start_file("t_data_0.BIN", options)?;
    let expected = [1.25_f64, 2.5_f64];
    for value in expected {
        zip_writer.write_all(&value.to_le_bytes())?;
    }
    zip_writer.finish()?;

    let (_xml_content, period_data) = SolutionDataset::read_zip_archive(&zip_path, "", &mut None)?;
    let data = period_data
        .get(&0)
        .ok_or_else(|| eyre!("expected period data for digit 0"))?;

    match data {
        PeriodData::CompressedZipEntry(_) => {},
        _ => return Err(eyre!("expected deflated ZIP period data metadata")),
    }

    Ok(())
}

#[test]
fn read_zip_archive_uses_zip_offsets_for_stored_bin_entries() -> Result<()> {
    let temp_dir = tempfile::TempDir::new()?;
    let zip_path = temp_dir.path().join("Model_Base_Solution.zip");
    let value_count = 300_000usize;
    let mut expected = Vec::with_capacity(value_count * 8);

    let zip_file = std::fs::File::create(&zip_path)?;
    let mut zip_writer = zip::ZipWriter::new(zip_file);
    let options =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);

    zip_writer.start_file("Model Base Solution.xml", options)?;
    zip_writer.write_all(b"<SolutionDataset />")?;

    zip_writer.start_file("t_data_0.BIN", options)?;
    let mut state = 0x1234_5678_9abc_def0u64;
    for _ in 0..value_count {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        let value = f64::from_bits(state);
        let bytes = value.to_le_bytes();
        expected.extend_from_slice(&bytes);
        zip_writer.write_all(&bytes)?;
    }
    zip_writer.finish()?;

    let (_xml_content, period_data) = SolutionDataset::read_zip_archive(&zip_path, "", &mut None)?;
    let data = period_data
        .get(&0)
        .ok_or_else(|| eyre!("expected period data for digit 0"))?;
    match data {
        PeriodData::ZipEntry(_) => {},
        _ => return Err(eyre!("expected stored ZIP period data metadata")),
    }

    for offset in [0usize, 8 * 123, 8 * 4097 + 3, expected.len() - 19] {
        let mut actual = vec![0u8; 19];
        data.read_exact_at(offset as u64, &mut actual)?;
        assert_eq!(actual, expected[offset..offset + 19]);
    }

    Ok(())
}

fn write_xml_zip(path: &std::path::Path, entries: &[(&str, &str)]) -> Result<()> {
    let mut writer = zip::ZipWriter::new(std::fs::File::create(path)?);
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    for &(name, xml) in entries {
        writer.start_file(name, options)?;
        writer.write_all(xml.as_bytes())?;
    }
    writer.finish()?;
    Ok(())
}

#[test]
fn solution_xml_zip_rejects_unrelated_xml_even_when_names_match() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    for name in ["renamed.xml", "unrelated.xml"] {
        let path = temp_dir.path().join("renamed.zip");
        write_xml_zip(&path, &[(name, "<Other/>")])?;
        let error = SolutionDataset::default()
            .with_zip_file(&path)
            .expect_err("ZIP has no solution XML");
        assert!(error.to_string().contains("SolutionDataset"));
    }
    Ok(())
}

#[test]
fn solution_xml_zip_ranks_only_valid_roots_by_name_then_archive_order() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let path = temp_dir.path().join("Model Base Solution.zip");
    let actual = "\u{feff}<?xml version='1.0'?><!-- solution --><s:SolutionDataset xmlns:s='urn:solution'><t_model><model_id>1</model_id><name>actual</name></t_model></s:SolutionDataset>";
    write_xml_zip(
        &path,
        &[
            ("fallback.xml", "<SolutionDataset/>"),
            ("Model Base Solution.xml", "<Other/>"),
            ("Base metadata.xml", "<Other><SolutionDataset/></Other>"),
            ("nested/BASE results.XML", actual),
            ("Base later.xml", "<SolutionDataset/>"),
        ],
    )?;
    let dataset = SolutionDataset::default().with_zip_file(&path)?;
    assert_eq!(dataset.model[&1].name, "actual");

    write_xml_zip(
        &path,
        &[
            ("Base results.xml", "<SolutionDataset/>"),
            ("Model Base Solution.xml", actual),
        ],
    )?;
    let dataset = SolutionDataset::default().with_zip_file(&path)?;
    assert_eq!(dataset.model[&1].name, "actual");
    Ok(())
}

#[test]
fn renamed_zip_selects_solution_xml_instead_of_parameters() -> Result<()> {
    let temp_dir = tempfile::TempDir::new()?;
    let zip_path = temp_dir.path().join("renamed.zip");
    write_xml_zip(
        &zip_path,
        &[
            (
                "PLEXOS_Param.xml",
                "<UndocumentedParam><Attributes/></UndocumentedParam>",
            ),
            ("renamed.xml", "<Other/>"),
            (
                "Model actual Solution.xml",
                "<SolutionDataset xmlns=\"urn:solution\"><t_model><model_id>1</model_id><name>actual</name></t_model></SolutionDataset>",
            ),
        ],
    )?;

    let dataset = SolutionDataset::default().with_zip_file(&zip_path)?;
    assert_eq!(dataset.model.len(), 1);
    assert_eq!(dataset.model.get(&1).expect("model exists").name, "actual");
    Ok(())
}

const MINIMAL_SOLUTION_XML: &[u8] = b"<SolutionDataset xmlns=\"urn:solution\"><t_model><model_id>1</model_id><name>actual</name></t_model></SolutionDataset>";

fn assert_output_rejected_as_source(
    dataset: &SolutionDataset,
    output: &std::path::Path,
    source: &std::path::Path,
) -> Result<()> {
    let original = std::fs::read(source)?;
    for overwrite in [true, false] {
        let err = dataset
            .to_duckdb(output)
            .with_overwrite(overwrite)
            .run()
            .expect_err("writing over the source must fail");
        assert!(
            err.to_string().contains("refers to the input"),
            "unexpected error for {}: {err}",
            output.display()
        );
        assert_eq!(std::fs::read(source)?, original, "source must be untouched");
    }
    Ok(())
}

fn assert_no_stage_dirs(dir: &std::path::Path) -> Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name();
        assert!(
            !name.to_string_lossy().starts_with("plexos2duckdb-stage-"),
            "rejected output must not leave staging directories"
        );
    }
    Ok(())
}

#[test]
fn overwrite_rejects_zip_source_and_its_aliases() -> Result<()> {
    let temp_dir = tempfile::TempDir::new()?;
    let zip_path = temp_dir.path().join("Model actual Solution.zip");
    write_xml_zip(
        &zip_path,
        &[(
            "Model actual Solution.xml",
            std::str::from_utf8(MINIMAL_SOLUTION_XML)?,
        )],
    )?;
    let dataset = SolutionDataset::default().with_zip_file(&zip_path)?;

    assert_output_rejected_as_source(&dataset, &zip_path, &zip_path)?;
    // Alternate spelling of the same path.
    let dotted = temp_dir.path().join(".").join("Model actual Solution.zip");
    assert_output_rejected_as_source(&dataset, &dotted, &zip_path)?;
    #[cfg(unix)]
    {
        let symlink = temp_dir.path().join("alias.zip");
        std::os::unix::fs::symlink(&zip_path, &symlink)?;
        assert_output_rejected_as_source(&dataset, &symlink, &zip_path)?;
        assert!(symlink.is_symlink(), "symlink alias must be untouched");
        let hard_link = temp_dir.path().join("hardlink.duckdb");
        std::fs::hard_link(&zip_path, &hard_link)?;
        assert_output_rejected_as_source(&dataset, &hard_link, &zip_path)?;
    }
    assert_no_stage_dirs(temp_dir.path())?;

    // A distinct, pre-existing output is still replaced when overwriting.
    let output = temp_dir.path().join("out.duckdb");
    std::fs::write(&output, b"stale")?;
    dataset.to_duckdb(&output).with_overwrite(true).run()?;
    assert_ne!(std::fs::read(&output)?, b"stale");
    Ok(())
}

#[test]
fn overwrite_rejects_xml_source() -> Result<()> {
    let temp_dir = tempfile::TempDir::new()?;
    let xml_path = temp_dir.path().join("Model actual Solution.xml");
    std::fs::write(&xml_path, MINIMAL_SOLUTION_XML)?;
    let dataset = SolutionDataset::default().with_xml_file(&xml_path)?;
    assert_output_rejected_as_source(&dataset, &xml_path, &xml_path)?;

    let output = temp_dir.path().join("Model actual Solution.duckdb");
    dataset.to_duckdb(&output).with_overwrite(true).run()?;
    assert!(output.is_file());
    assert_eq!(std::fs::read(&xml_path)?, MINIMAL_SOLUTION_XML);
    Ok(())
}

#[test]
fn overwrite_rejects_standalone_period_data_file() -> Result<()> {
    let temp_dir = tempfile::TempDir::new()?;
    let bin_path = temp_dir.path().join("t_data_0.BIN");
    std::fs::write(&bin_path, 1.5_f64.to_le_bytes())?;
    let dataset = SolutionDataset::default()
        .with_xml_string(std::str::from_utf8(MINIMAL_SOLUTION_XML)?)?
        .with_period_data(indexmap::IndexMap::from([(
            0,
            std::fs::File::open(&bin_path)?,
        )]));
    assert_output_rejected_as_source(&dataset, &bin_path, &bin_path)?;
    Ok(())
}

#[test]
fn duckdb_output_names_must_not_shadow_generated_schemas() {
    for name in [
        "data.duckdb",
        "Data.duckdb",
        "RAW.db",
        "processed",
        "processed.v1.duckdb",
        ".report.duckdb",
        "out/raw.duckdb",
    ] {
        let err = validate_duckdb_output_path(std::path::Path::new(name)).expect_err(name);
        assert!(
            err.to_string()
                .contains("Unsupported DuckDB output file name"),
            "{name}: {err}"
        );
    }
    for name in [
        "main.duckdb",
        "plexos_data.duckdb",
        "data_2024.duckdb",
        "results.data.duckdb",
        "raw/results.duckdb",
        "",
    ] {
        validate_duckdb_output_path(std::path::Path::new(name))
            .unwrap_or_else(|err| panic!("{name}: {err}"));
    }
}

#[test]
fn to_duckdb_rejects_schema_shadowing_names_before_staging() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("Data.duckdb");
    let err = SolutionDataset::default()
        .to_duckdb(&path)
        .run()
        .expect_err("Data.duckdb must be rejected");
    assert!(err.to_string().contains("`data` schema"), "{err}");
    assert_eq!(std::fs::read_dir(temp.path())?.count(), 0);
    Ok(())
}
