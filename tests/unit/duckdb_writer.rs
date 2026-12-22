use super::data::DataWriteQueue;
use super::parquet_writer::ExternalParquetLayout;
use super::plan::DataTableWritePlan;
use super::*;
use crate::solution::{Key, KeyIndex, Phase, ResultGroup, ResultGroupKey};
use color_eyre::eyre::eyre;
use std::io::{Read as _, Write as _};

fn build_small_database() -> Result<(tempfile::TempDir, std::path::PathBuf)> {
    let output_dir = tempfile::TempDir::new()?;
    let db_path = output_dir.path().join("result.duckdb");
    let (con, stage_dir) = publication::open_duckdb_write_connection(&db_path)?;

    con.execute_batch(
        "
          CREATE TABLE numbers(value INTEGER);
          INSERT INTO numbers VALUES (1), (2), (3);
        ",
    )?;
    publication::persist_duckdb_database(con, stage_dir, &db_path, false)?;

    Ok((output_dir, db_path))
}

fn assert_small_database(db_path: &std::path::Path) -> Result<()> {
    let wal_path = std::path::PathBuf::from(format!("{}.wal", db_path.to_string_lossy()));
    assert!(
        db_path.exists(),
        "expected persisted database at {}",
        db_path.display()
    );
    assert!(
        db_path.is_file(),
        "expected persisted database to be a regular file at {}",
        db_path.display()
    );
    assert!(
        !wal_path.exists(),
        "expected checkpointed database without WAL sidecar at {}",
        wal_path.display()
    );

    // The staging tempdir lives beside the destination and must be gone
    // once `persist_duckdb_database` returns (renamed into place and
    // tempdir dropped).
    let parent = db_path.parent().expect("db_path has a parent");
    let leftover_stage_dirs: Vec<std::path::PathBuf> = std::fs::read_dir(parent)?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("plexos2duckdb-stage-"))
        })
        .collect();
    assert!(
        leftover_stage_dirs.is_empty(),
        "expected no staging tempdirs beside {}, found {:?}",
        db_path.display(),
        leftover_stage_dirs,
    );

    let con = duckdb::Connection::open(db_path)?;
    let mut stmt = con.prepare("SELECT COUNT(*), SUM(value) FROM numbers;")?;
    let mut rows = stmt.query([])?;
    let row = rows
        .next()?
        .ok_or_else(|| eyre!("expected numbers query to return a row"))?;
    let row_count: i64 = row.get(0)?;
    let total: i64 = row.get(1)?;
    assert_eq!(row_count, 3);
    assert_eq!(total, 6);
    Ok(())
}

fn file_period_table_specs() -> [(&'static str, [f64; 3]); 4] {
    [
        ("MetricA", [1.0, 2.5, 3.75]),
        ("MetricB", [10.0, 11.5, 12.75]),
        ("MetricC", [20.0, 21.5, 22.75]),
        ("MetricD", [30.0, 31.5, 32.75]),
    ]
}

fn write_file_period_data_database(
    threads: usize,
) -> Result<(tempfile::TempDir, std::path::PathBuf)> {
    let output_dir = tempfile::TempDir::new()?;
    let bin_path = output_dir.path().join("t_data_0.BIN");
    let mut bin_file = std::fs::File::create(&bin_path)?;

    let mut key = indexmap::IndexMap::with_hasher(ahash::RandomState::new());
    let mut key_index = Vec::new();
    let mut data_tables = Vec::new();
    let mut byte_position = 0u64;

    for (table_idx, (property, values)) in file_period_table_specs().into_iter().enumerate() {
        for value in values {
            bin_file.write_all(&value.to_le_bytes())?;
        }

        let key_id = 100 + i64::try_from(table_idx)?;
        let sample_id = 200 + i64::try_from(table_idx)?;
        let band_id = 300 + i64::try_from(table_idx)?;
        let membership_id = 400 + i64::try_from(table_idx)?;
        let property_id = 500 + i64::try_from(table_idx)?;
        let period_offset = i64::try_from(table_idx)? * 10;
        key.insert(
            key_id,
            Key {
                key_id,
                phase_id: 4,
                is_summary: false,
                band_id,
                membership_id,
                model_id: 1,
                property_id,
                sample_id,
                timeslice_id: 0,
            },
        );
        let index_id = key_index.len();
        key_index.push(KeyIndex {
            key_id,
            period_type_id: 0,
            length: u64::try_from(values.len())?,
            position: byte_position,
            period_offset,
        });
        let (parent_class, collection) = ("System", "FileFixture");
        let report_path = ["ST", "Interval", parent_class, collection, property].map(str::to_owned);
        data_tables.push(ResultGroup {
            key: ResultGroupKey {
                phase: Phase::ST,
                period_type_id: 0,
                collection_id: 1,
                property_id,
                is_summary: false,
            },
            name: report_path.join("__"),
            report_path,
            parent_class_id: 1,
            parent_class: parent_class.to_owned(),
            child_class_id: 2,
            child_class: "FileFixture".to_owned(),
            collection: collection.to_owned(),
            property: property.to_owned(),
            index_ids: vec![index_id],
        });
        let bytes_written = u64::try_from(values.len())?
            .checked_mul(8)
            .ok_or_else(|| eyre!("test BIN byte length overflow"))?;
        byte_position = byte_position
            .checked_add(bytes_written)
            .ok_or_else(|| eyre!("test BIN byte position overflow"))?;
    }
    drop(bin_file);

    let mut period_data = indexmap::IndexMap::new();
    period_data.insert(0, std::fs::File::open(&bin_path)?);

    let base_time =
        chrono::DateTime::parse_from_rfc3339("2020-01-01T00:00:00Z")?.with_timezone(&chrono::Utc);
    let mut timestamp_block = std::collections::BTreeMap::new();
    let mut timestamps = Vec::new();
    for block_id in 1_i64..=40 {
        timestamps.push((block_id, base_time + chrono::Duration::hours(block_id - 1)));
    }
    timestamp_block.insert("ST__Interval".to_string(), timestamps);

    let mut dataset = SolutionDataset::default()
        .with_file(output_dir.path().join("source.xml"))
        .with_model_name("file-period-data".to_string())
        .with_period_data(period_data);
    dataset.key = key;
    dataset.key_index = key_index;
    dataset.timestamp_block = timestamp_block;
    dataset.data_tables = data_tables;

    let db_path = output_dir
        .path()
        .join(format!("file_period_threads_{threads}.duckdb"));
    dataset
        .to_duckdb(&db_path)
        .with_data_write_threads(threads)
        .run()?;

    Ok((output_dir, db_path))
}

fn assert_file_period_data(db_path: &std::path::Path) -> Result<()> {
    let con = duckdb::Connection::open(db_path)?;
    for (table_idx, (property, expected_values)) in
        file_period_table_specs().into_iter().enumerate()
    {
        let table_name = format!("ST__Interval__System__FileFixture__{property}");
        let key_id = 100 + i64::try_from(table_idx)?;
        let sample_id = 200 + i64::try_from(table_idx)?;
        let band_id = 300 + i64::try_from(table_idx)?;
        let membership_id = 400 + i64::try_from(table_idx)?;
        let period_offset = i64::try_from(table_idx)? * 10;
        let table_ident = quote_ident(&table_name);
        let mut stmt = con.prepare(&format!(
            "SELECT key_id, sample_id, band_id, membership_id, block_id, value
             FROM data.{table_ident}
             ORDER BY block_id;"
        ))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, f64>(5)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        assert_eq!(rows.len(), expected_values.len());
        for (value_idx, row) in rows.into_iter().enumerate() {
            let expected_block_id = period_offset + i64::try_from(value_idx)? + 1;
            assert_eq!(row.0, key_id);
            assert_eq!(row.1, sample_id);
            assert_eq!(row.2, band_id);
            assert_eq!(row.3, membership_id);
            assert_eq!(row.4, expected_block_id);
            assert_eq!(row.5, expected_values[value_idx]);
        }
    }
    Ok(())
}

#[test]
fn persist_database_renames_staging_file_into_place() -> Result<()> {
    let (_output_dir, db_path) = build_small_database()?;
    assert_small_database(&db_path)
}

fn publish_empty_database(db_path: &std::path::Path, overwrite: bool) -> Result<()> {
    let (con, stage_dir) = publication::open_duckdb_write_connection(db_path)?;
    publication::persist_duckdb_database(con, stage_dir, db_path, overwrite)
}

#[test]
fn persist_database_preserves_wal_even_without_main_file() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("result.duckdb");
    let wal = dir.path().join("result.duckdb.wal");
    std::fs::write(&wal, b"pending changes")?;
    for overwrite in [false, true] {
        let err = publish_empty_database(&db, overwrite).unwrap_err();
        assert!(err.to_string().contains("result.duckdb.wal"));
        assert!(!db.try_exists()?);
        assert_eq!(std::fs::read(&wal)?, b"pending changes");
    }
    std::fs::write(&db, b"original database")?;
    let err = publish_empty_database(&db, true).unwrap_err();
    assert!(err.to_string().contains("result.duckdb.wal"));
    assert_eq!(std::fs::read(&db)?, b"original database");
    assert_eq!(std::fs::read(&wal)?, b"pending changes");
    Ok(())
}

#[test]
fn persist_database_refuses_active_writer_without_wal() -> Result<()> {
    const PROBE: &str = "PLEXOS2DUCKDB_TEST_WRITER_PROBE";
    if let Some(db) = std::env::var_os(PROBE) {
        let db = std::path::Path::new(&db);
        let err = publication::lock_existing_destination(db).unwrap_err();
        assert!(err.to_string().contains("cannot lock"));
        // A stale --exact test path also exits successfully, but never writes this marker.
        std::fs::write(db.with_extension("probe"), [])?;
        return Ok(());
    }

    let (_dir, db) = build_small_database()?;
    let writer = duckdb::Connection::open(&db)?;
    assert!(!db.with_extension("duckdb.wal").try_exists()?);
    let err = publish_empty_database(&db, true).unwrap_err();
    assert!(err.to_string().contains("cannot lock"));

    // A separate process must still see DuckDB's lock after our local probe.
    let status = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "database::duckdb_writer_tests::persist_database_refuses_active_writer_without_wal",
        ])
        .env(PROBE, &db)
        .status()?;
    assert!(status.success());
    assert!(
        db.with_extension("probe").is_file(),
        "lock probe did not run"
    );
    drop(writer);
    assert_small_database(&db)
}

#[test]
fn persist_database_force_replaces_closed_database() -> Result<()> {
    let (_dir, db) = build_small_database()?;
    assert!(publish_empty_database(&db, false).is_err());
    assert_small_database(&db)?;
    publish_empty_database(&db, true)?;
    let con = duckdb::Connection::open(&db)?;
    let count: i64 = con.query_row(
        "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'numbers'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(count, 0);
    Ok(())
}

#[test]
fn file_period_data_writes_directly_with_one_thread() -> Result<()> {
    let (_output_dir, db_path) = write_file_period_data_database(1)?;
    assert_file_period_data(&db_path)
}

#[test]
fn file_period_data_writes_directly_with_four_threads() -> Result<()> {
    let (_output_dir, db_path) = write_file_period_data_database(4)?;
    assert_file_period_data(&db_path)
}

#[test]
fn hive_partition_labels_round_trip_without_changing_the_path() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let con = duckdb::Connection::open_in_memory()?;
    for label in [
        "Units Generating",
        "CO₂/MWh = 50% + [A]*?",
        r"..\..\value=123",
        "A%2FB",
        "A/B",
        "Trailing. ",
        "__HIVE_DEFAULT_PARTITION__",
    ] {
        let encoded = ExternalParquetLayout::partition_value(label);
        assert!(!encoded.contains(['/', '\\', '=', '[', ']', '*', '?']));
        assert!(!encoded.ends_with(['.', ' ']));
        let dir = temp.path().join(format!("property={encoded}"));
        std::fs::create_dir(&dir)?;
        let file = SolutionDataset::path_string(&dir.join("part-00000.parquet"));
        con.execute("COPY (SELECT 1 AS x) TO ? (FORMAT PARQUET)", [&file])?;
        let decoded: String = con.query_row(
            "SELECT property FROM read_parquet(?, hive_partitioning=true)",
            [&file],
            |row| row.get(0),
        )?;
        assert_eq!(decoded, label);
    }
    Ok(())
}

fn partitioned_data_table() -> (SolutionDataset, DataTableWritePlan) {
    let mut dataset = SolutionDataset::default();
    for (key_id, sample_id, membership_id, band_id, length) in [
        (1, 2, 1, 1, 250_000),
        (2, 1, 2, 1, 50_000),
        (3, 1, 1, 2, 50_000),
        (4, 1, 1, 1, 50_000),
    ] {
        dataset.key.insert(
            key_id,
            Key {
                key_id,
                sample_id,
                membership_id,
                band_id,
                ..Default::default()
            },
        );
        dataset.key_index.push(KeyIndex {
            key_id,
            length,
            ..Default::default()
        });
    }
    let plan = DataTableWritePlan {
        table_name: "Generation".into(),
        index_ids: vec![0, 1, 2, 3],
        estimated_values: 400_000,
    };
    (dataset, plan)
}

#[test]
fn parquet_parts_follow_sample_order_even_when_larger_parts_run_first() -> Result<()> {
    let (dataset, mut plan) = partitioned_data_table();
    dataset.order_parquet_series(&mut plan.index_ids)?;
    let queue = DataWriteQueue::new(dataset.partition_data_table_plans(vec![plan], 2)?);
    let (part, larger) = queue.next()?.unwrap();
    assert_eq!((part, larger.index_ids), (1, vec![0]));
    let (part, smaller) = queue.next()?.unwrap();
    assert_eq!((part, smaller.index_ids), (0, vec![3, 2, 1]));
    assert!(queue.next()?.is_none());
    Ok(())
}

#[test]
fn data_workers_report_partitioned_table_once() -> Result<()> {
    let (dataset, plan) = partitioned_data_table();
    let bin = tempfile::tempfile()?;
    bin.set_len(250_000 * 8)?;
    let dataset = dataset.with_period_data([(0, bin)].into_iter().collect());
    let dir = tempfile::tempdir()?;
    let layout = ExternalParquetLayout {
        root: dir.path().to_owned(),
        table_dirs: [(plan.table_name.clone(), dir.path().to_owned())].into(),
    };

    for target in [None, Some(&layout)] {
        let mut con = duckdb::Connection::open_in_memory()?;
        con.execute_batch("CREATE SCHEMA data;")?;
        if target.is_none() {
            dataset.create_data_table(&mut con, &plan)?;
        }
        let mut events = Vec::new();
        dataset.write_data_tables(
            &mut con,
            vec![plan.clone()],
            Some(2),
            target,
            None,
            &mut Some(&mut |update| {
                if let DuckdbProgress::Event(event) = update {
                    events.push(event);
                }
            }),
        )?;
        let mut partitions = 0;
        let mut tables = 0;
        let mut finished = Vec::new();
        assert!(matches!(
            events[0],
            ProgressEvent::DataWriteStart {
                rows: 400_000,
                partitions: 2,
                workers: 2
            }
        ));
        for event in events {
            match event {
                ProgressEvent::DataWorkerTableEnd { .. } => partitions += 1,
                ProgressEvent::DataTableStart {
                    index,
                    total,
                    table_name,
                    keys,
                } => {
                    assert_eq!((index, total, keys, partitions), (1, 1, 4, 2));
                    assert_eq!(table_name, plan.table_name);
                    tables += 1;
                },
                ProgressEvent::DataWorkerFinished { completed, .. } => finished.push(completed),
                _ => {},
            }
        }
        assert_eq!(
            (tables, finished.len(), finished.iter().sum::<usize>()),
            (1, 2, 2)
        );
        let rows: i64 = con.query_row("SELECT count(*) FROM data.Generation", [], |r| r.get(0))?;
        assert_eq!(rows, 400_000);
    }
    Ok(())
}

#[test]
fn data_workers_surface_write_error_before_incomplete_table_error() -> Result<()> {
    let (mut dataset, plan) = partitioned_data_table();
    dataset.key_index[0].position = 1;
    let mut con = duckdb::Connection::open_in_memory()?;
    con.execute_batch("CREATE SCHEMA data;")?;
    dataset.create_data_table(&mut con, &plan)?;
    let error = dataset
        .write_data_tables(&mut con, vec![plan], Some(1), None, None, &mut None)
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "Data worker 1 failed: BIN position misaligned for key_id 1 (pos_bytes=1)"
    );
    Ok(())
}

#[test]
fn materializes_only_compressed_period_data_used_by_plans() -> Result<()> {
    let temp_dir = tempfile::TempDir::new()?;
    let zip_path = temp_dir.path().join("Model_Base_Solution.zip");

    let zip_file = std::fs::File::create(&zip_path)?;
    let mut zip_writer = zip::ZipWriter::new(zip_file);
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);

    zip_writer.start_file("Model Base Solution.xml", options)?;
    zip_writer.write_all(b"<SolutionDataset />")?;

    zip_writer.start_file("t_data_0.BIN", options)?;
    for value in [1.25_f64, 2.5_f64] {
        zip_writer.write_all(&value.to_le_bytes())?;
    }

    zip_writer.start_file("t_data_1.BIN", options)?;
    let expected = [10.0_f64, 20.0_f64];
    for value in expected {
        zip_writer.write_all(&value.to_le_bytes())?;
    }
    zip_writer.finish()?;

    let mut dataset = SolutionDataset::default().with_zip_file(&zip_path)?;
    dataset.key_index = vec![KeyIndex {
        key_id: 10,
        period_type_id: 1,
        length: 2,
        position: 0,
        period_offset: 0,
    }];
    let plans = vec![DataTableWritePlan {
        table_name: "selected_table".to_string(),
        index_ids: vec![0],
        estimated_values: 2,
    }];
    let mut progress: Option<&mut dyn FnMut(DuckdbProgress)> = None;

    let materialized = dataset
        .prepare_period_data_for_plans(&plans, temp_dir.path(), &mut progress)?
        .ok_or_else(|| eyre!("expected selected compressed period data to be materialized"))?;

    assert!(
        materialized.get(0).is_none(),
        "unselected compressed period data should not be materialized"
    );
    let file = materialized
        .get(1)
        .ok_or_else(|| eyre!("selected compressed period data was not materialized"))?;

    let mut actual = [0u8; 16];
    SolutionDataset::read_exact_at(file, 0, &mut actual)?;

    let first = f64::from_le_bytes(actual[0..8].try_into().expect("slice length matches"));
    let second = f64::from_le_bytes(actual[8..16].try_into().expect("slice length matches"));

    assert_eq!(first, 10.0);
    assert_eq!(second, 20.0);
    Ok(())
}

#[test]
fn stored_bin_checksum_is_checked_before_publishing_selected_results() -> Result<()> {
    use std::io::{Seek, SeekFrom};
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("solution.zip");
    let mut original = zip::ZipArchive::new(std::fs::File::open(
        "tests/data/plexos-solution-files/Model_Base_LT_Solution.zip",
    )?)?;
    let mut writer = zip::ZipWriter::new(std::fs::File::create(&path)?);
    let options =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    for i in 0..original.len() {
        let mut entry = original.by_index(i)?;
        writer.start_file(entry.name()?, options)?;
        std::io::copy(&mut entry, &mut writer)?;
    }
    drop(writer.finish()?);
    let offset = {
        let mut archive = zip::ZipArchive::new(std::fs::File::open(&path)?)?;
        archive.by_name("t_data_0.BIN")?.data_start().unwrap()
    };
    // Alter one value without changing offsets, lengths or the recorded CRC.
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut byte = [0u8];
    file.read_exact(&mut byte)?;
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(&[byte[0] ^ 1])?;
    drop(file);

    let dataset = SolutionDataset::default().with_zip_file(&path)?;
    let db = temp.path().join("results.duckdb");
    // The intact daily BIN can still be used independently.
    dataset
        .to_duckdb(&db)
        .with_data_table_name_pattern(regex::Regex::new("^LT__Day__")?)
        .run()?;
    let original = std::fs::read(&db)?;
    for external in [false, true] {
        let mut builder = dataset.to_duckdb(&db).with_overwrite(true);
        if external {
            builder = builder.with_external_data_parquet_dir("exports");
        }
        let err = builder
            .run()
            .expect_err("corrupt BIN must prevent publication");
        assert!(err.to_string().contains("t_data_0.BIN"), "{err}");
        assert_eq!(std::fs::read(&db)?, original);
    }
    assert!(!temp.path().join("exports").exists());
    Ok(())
}
