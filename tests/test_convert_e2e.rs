use std::{
    collections::{BTreeSet, HashMap},
    path::{Path, PathBuf},
    process::Command,
};

use duckdb::Connection;
use rstest::fixture;

const EXPECTED_DATA_COLUMNS: &[&str] = &[
    "key_id",
    "sample_id",
    "band_id",
    "membership_id",
    "block_id",
    "value",
];
const EXPECTED_PROCESSED_CLASSES_COLUMNS: &[&str] = &["class_id", "class", "class_group"];
const EXPECTED_PROCESSED_MEMBERSHIPS_COLUMNS: &[&str] = &[
    "membership_id",
    "parent_id",
    "child_id",
    "collection",
    "parent_name",
    "parent_class",
    "parent_group",
    "parent_category",
    "child_name",
    "child_class",
    "child_group",
    "child_category",
    "kind",
];
const EXPECTED_PROCESSED_OBJECTS_COLUMNS: &[&str] =
    &["id", "name", "category", "class_group", "class"];
const EXPECTED_PROCESSED_PROPERTIES_COLUMNS: &[&str] = &[
    "property_id",
    "is_summary",
    "collection",
    "property",
    "unit",
];
const EXPECTED_TIMESTAMP_BLOCK_COLUMNS: &[&str] = &["block_id", "datetime", "interval_length"];
const EXPECTED_REPORT_COLUMNS: &[&str] = &[
    "band",
    "sample_name",
    "parent_name",
    "child_name",
    "category",
    "timestamp",
    "interval_length",
    "property",
    "value",
    "unit",
];
const EXPECTED_SCHEMAS: &[&str] = &["data", "main", "processed", "raw", "report"];
const EXPECTED_RAW_TABLES: &[(&str, &[&str])] = &[
    ("config", &["element", "value"]),
    (
        "memberships",
        &[
            "membership_id",
            "collection_id",
            "collection",
            "child_id",
            "child_name",
            "child_category",
            "child_category_class",
            "parent_id",
            "parent_name",
            "parent_category",
            "parent_category_class",
            "child_class_id",
            "child_class_name",
            "parent_class_id",
            "parent_class_name",
            "kind",
        ],
    ),
    (
        "collections",
        &[
            "collection_id",
            "parent_class_id",
            "child_class_id",
            "name",
            "complement_name",
        ],
    ),
    ("classes", &["class_id", "name", "class_group_id"]),
    ("class_groups", &["class_group_id", "name"]),
    ("categories", &["category_id", "class_id", "rank", "name"]),
    ("bands", &["band_id"]),
    ("models", &["model_id", "name"]),
    (
        "objects",
        &[
            "object_id",
            "class_id",
            "name",
            "category_id",
            "index",
            "is_show",
        ],
    ),
    (
        "keys",
        &[
            "key_id",
            "membership_id",
            "model_id",
            "phase_id",
            "property_id",
            "is_summary",
            "band_id",
            "sample_id",
            "timeslice_id",
        ],
    ),
    (
        "key_indexes",
        &[
            "key_id",
            "period_type_id",
            "position",
            "length",
            "period_offset",
        ],
    ),
    (
        "properties",
        &[
            "property_id",
            "name",
            "summary_name",
            "enum_id",
            "unit_id",
            "summary_unit_id",
            "is_multi_band",
            "is_period",
            "is_summary",
            "collection_id",
        ],
    ),
    ("timeslices", &["timeslice_id", "timeslice_name"]),
    (
        "samples",
        &[
            "sample_id",
            "sample_name",
            "sample_phase_id",
            "sample_weight",
        ],
    ),
    ("units", &["unit_id", "unit_name", "lang_id"]),
    ("memo_objects", &["value", "column_id", "object_id"]),
    (
        "custom_columns",
        &["column_id", "name", "position", "class_id"],
    ),
    ("attribute_data", &["object_id", "attribute_id", "value"]),
    (
        "attributes",
        &["attribute_id", "name", "lang_id", "class_id", "description"],
    ),
];

#[fixture]
fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/data/plexos-solution-files")
}

#[fixture]
fn temp_dir() -> tempfile::TempDir {
    tempfile::TempDir::new().expect("create temp dir")
}

fn generated_output_path(temp_dir: &tempfile::TempDir, fixture_name: &str) -> PathBuf {
    temp_dir
        .path()
        .join(format!("{}.duckdb", fixture_name.replace(' ', "_")))
}

fn solution_zip_fixture_paths(fixture_dir: &Path) -> Vec<PathBuf> {
    let mut paths = std::fs::read_dir(fixture_dir)
        .expect("read fixture directory")
        .map(|entry| entry.expect("read fixture directory entry").path())
        .filter(|path| {
            path.extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("zip"))
        })
        .collect::<Vec<_>>();
    paths.sort_by(|left, right| left.file_name().cmp(&right.file_name()));
    paths
}

fn run_convert(source_path: &Path, output_path: &Path) {
    run_convert_with_args(source_path, output_path, &[]);
}

fn run_convert_with_args(source_path: &Path, output_path: &Path, extra_args: &[&str]) {
    let output = run_convert_output(source_path, output_path, extra_args);

    assert!(
        output.status.success(),
        "conversion failed for {}\nstdout:\n{}\nstderr:\n{}",
        source_path.display(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn open_connection(db_path: &Path) -> Connection {
    Connection::open(db_path).expect("open generated duckdb file")
}

fn fetch_table_schemas(con: &Connection) -> BTreeSet<String> {
    con.prepare("SELECT DISTINCT table_schema FROM information_schema.tables ORDER BY table_schema")
        .expect("prepare schema query")
        .query_map([], |row| row.get::<_, String>(0))
        .expect("run schema query")
        .collect::<std::result::Result<BTreeSet<_>, _>>()
        .expect("collect schema rows")
}

fn fetch_metadata(con: &Connection) -> HashMap<String, String> {
    con.prepare("SELECT key, value FROM main.plexos2duckdb")
        .expect("prepare metadata query")
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?.unwrap_or_default(),
            ))
        })
        .expect("run metadata query")
        .collect::<std::result::Result<HashMap<_, _>, _>>()
        .expect("collect metadata rows")
}

fn fetch_table_names(con: &Connection, schema: &str, table_type: &str) -> Vec<String> {
    con.prepare(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_type = ? ORDER BY table_name",
    )
    .expect("prepare table listing query")
    .query_map([schema, table_type], |row| row.get::<_, String>(0))
    .expect("run table listing query")
    .collect::<std::result::Result<Vec<_>, _>>()
    .expect("collect table names")
}

fn count_parquet_files(path: &Path) -> usize {
    let mut count = 0usize;
    let mut pending = vec![path.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(path).expect("read parquet directory") {
            let entry = entry.expect("read parquet directory entry");
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
            {
                count += 1;
            }
        }
    }
    count
}

fn fetch_column_names(con: &Connection, schema: &str, table: &str) -> Vec<String> {
    con.prepare(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
    )
    .expect("prepare column listing query")
    .query_map([schema, table], |row| row.get::<_, String>(0))
    .expect("run column listing query")
    .collect::<std::result::Result<Vec<_>, _>>()
    .expect("collect column names")
}

fn assert_database_basics(db_path: &Path, source_path: &Path) {
    assert!(
        db_path.exists(),
        "expected output database at {}",
        db_path.display()
    );

    let con = open_connection(db_path);
    let schemas = fetch_table_schemas(&con);
    for schema in EXPECTED_SCHEMAS {
        assert!(
            schemas.contains(*schema),
            "missing schema {schema} in {} (actual: {:?})",
            db_path.display(),
            schemas
        );
    }

    let metadata = fetch_metadata(&con);
    assert_eq!(
        metadata.get("plexos_file").map(String::as_str),
        Some(source_path.to_string_lossy().as_ref()),
        "expected metadata source path to match fixture path"
    );
    assert!(
        metadata.contains_key("plexos2duckdb_version"),
        "missing converter version metadata"
    );
    assert!(
        metadata.contains_key("model_name"),
        "missing model name metadata"
    );

    let data_table_count: i64 = con
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='data' AND table_type='BASE TABLE'",
            [],
            |row| row.get(0),
        )
        .expect("count data tables");
    assert!(
        data_table_count > 0,
        "expected data tables in {}",
        db_path.display()
    );
}

fn assert_columns_exact(actual: &[String], expected: &[&str], context: &str) {
    let expected_vec = expected
        .iter()
        .map(|value| value.to_string())
        .collect::<Vec<_>>();
    assert_eq!(actual, expected_vec, "unexpected columns for {context}");
}

fn assert_report_view_shape(con: &Connection, view_name: &str, _metric_name: &str) {
    let columns = fetch_column_names(con, "report", view_name);
    let expected = EXPECTED_REPORT_COLUMNS
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>();
    assert_eq!(
        columns, expected,
        "unexpected columns for report.{view_name}"
    );
}

#[test]
fn renamed_solution_uses_source_model_name() -> color_eyre::Result<()> {
    let dir = temp_dir();
    let zip_path = dir.path().join("renamed.zip");
    std::fs::copy(fixture_dir().join("Model_Base_LT_Solution.zip"), &zip_path)?;
    std::fs::write(dir.path().join("Model ( Base_LT ) Log.txt"), "LT log")?;
    let output_path = zip_path.with_extension("duckdb");
    run_convert(&zip_path, &output_path);
    let metadata = fetch_metadata(&open_connection(&output_path));
    assert_eq!(metadata["model_name"], "Base_LT");
    assert_eq!(metadata["simulation_log"], "LT log");

    let xml_path = dir.path().join("renamed.xml");
    let mut archive = zip::ZipArchive::new(std::fs::File::open(&zip_path)?)?;
    std::io::copy(
        &mut archive.by_name("Model Base_LT Solution.xml")?,
        &mut std::fs::File::create(&xml_path)?,
    )?;
    for input in [&zip_path, &xml_path] {
        let output = Command::new(env!("CARGO_BIN_EXE_plexos2duckdb"))
            .args(["print-summary", "--format-diagnostics", "json", "--input"])
            .arg(input)
            .output()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let summary: serde_json::Value = serde_json::from_slice(&output.stdout)?;
        assert_eq!(summary["model_name"], "Base_LT");
    }
    Ok(())
}

#[test]
fn print_summary_parses_fixture_without_creating_database() {
    let fixture_dir = fixture_dir();
    let temp_dir = temp_dir();
    let fixture_name = "Model_Base_Solution.zip";
    // Put the input in a temp directory so a stray output cannot affect the fixture directory.
    let source_path = temp_dir.path().join(fixture_name);
    std::fs::copy(fixture_dir.join(fixture_name), &source_path).expect("copy solution fixture");
    let output_path = source_path.with_extension("duckdb");

    let output = Command::new(env!("CARGO_BIN_EXE_plexos2duckdb"))
        .arg("print-summary")
        .arg("--input")
        .arg(&source_path)
        .arg("--no-progress-bar")
        .output()
        .expect("run plexos2duckdb summary");

    assert!(
        output.status.success(),
        "summary failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!output_path.exists(), "summary must not create a database");

    let stdout = String::from_utf8(output.stdout).expect("summary output utf8");
    for expected in [
        "Summary of PLEXOS solution dataset:",
        "  models:",
        "  keys:",
        "  key indices:",
    ] {
        assert!(
            stdout.contains(expected),
            "missing summary line: {expected}"
        );
    }
}

#[test]
fn all_solution_zip_fixtures_convert_end_to_end() {
    let fixture_dir = fixture_dir();
    let temp_dir = temp_dir();
    let fixture_paths = solution_zip_fixture_paths(&fixture_dir);

    assert!(
        !fixture_paths.is_empty(),
        "expected at least one ZIP fixture"
    );

    for source_path in fixture_paths {
        let fixture_name = source_path
            .file_name()
            .and_then(|name| name.to_str())
            .expect("fixture file name utf8");
        let output_path = generated_output_path(&temp_dir, fixture_name);

        run_convert(&source_path, &output_path);
        assert_database_basics(&output_path, &source_path);
    }
}

#[test]
fn day_ahead_database_matches_detailed_schema_expectations() {
    let fixture_name = "Model DAY_AHEAD Solution.zip";
    let fixture_dir = fixture_dir();
    let temp_dir = temp_dir();
    let source_path = fixture_dir.join(fixture_name);
    let output_path = generated_output_path(&temp_dir, fixture_name);

    run_convert(&source_path, &output_path);
    let con = open_connection(&output_path);

    let schemas = fetch_table_schemas(&con);
    for schema in EXPECTED_SCHEMAS {
        assert!(schemas.contains(*schema), "missing schema {schema}");
    }

    let metadata_table_exists: bool = con
        .query_row(
            "SELECT COUNT(*) > 0 FROM information_schema.tables WHERE table_schema = 'main' AND table_name = 'plexos2duckdb'",
            [],
            |row| row.get(0),
        )
        .expect("check metadata table existence");
    assert!(metadata_table_exists, "missing main.plexos2duckdb");

    for (table, expected_columns) in EXPECTED_RAW_TABLES {
        let exists: bool = con
            .query_row(
                "SELECT COUNT(*) > 0 FROM information_schema.tables WHERE table_schema = 'raw' AND table_name = ?",
                [*table],
                |row| row.get(0),
            )
            .expect("check raw table existence");
        assert!(exists, "missing raw.{table}");

        let actual_columns = fetch_column_names(&con, "raw", table);
        for column in *expected_columns {
            assert!(
                actual_columns.iter().any(|actual| actual == column),
                "raw.{table} missing column {column} (actual: {:?})",
                actual_columns
            );
        }
    }

    let processed_views = fetch_table_names(&con, "processed", "VIEW");
    assert!(processed_views.len() >= 3, "expected processed.* views");

    let report_views = fetch_table_names(&con, "report", "VIEW");
    assert!(!report_views.is_empty(), "expected report.* views");

    let data_tables = fetch_table_names(&con, "data", "BASE TABLE");
    assert!(!data_tables.is_empty(), "no data.* tables found");

    let mut non_empty = false;
    for table in data_tables.iter().take(5) {
        let count: i64 = con
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM \"data\".\"{}\"",
                    table.replace('"', "\"\"")
                ),
                [],
                |row| row.get(0),
            )
            .expect("count rows in data table");
        if count > 0 {
            non_empty = true;
            break;
        }
    }
    assert!(non_empty, "all sampled data tables were empty");

    let report_view = &report_views[0];
    let mut stmt = con
        .prepare(&format!(
            "SELECT * FROM \"report\".\"{}\" LIMIT 5",
            report_view.replace('"', "\"\"")
        ))
        .expect("prepare report view query");
    let mut rows = stmt.query([]).expect("query report view");
    assert!(
        rows.next().expect("read report row").is_some(),
        "expected report view to return at least one row"
    );
}

#[test]
fn convert_external_data_parquet_dir_creates_parquet_backed_data_views() {
    let fixture_name = "Model_Base_LT_Solution.zip";
    let fixture_dir = fixture_dir();
    let temp_dir = temp_dir();
    let source_path = fixture_dir.join(fixture_name);
    let output_path = generated_output_path(&temp_dir, fixture_name);
    let external_dir = temp_dir.path().join("value=123/block_id=999");
    let external_dir_arg = external_dir
        .to_str()
        .expect("external path utf8")
        .to_string();

    run_convert_with_args(
        &source_path,
        &output_path,
        &[
            "--table-name-pattern",
            "^LT__Interval__System__(Batteries__Load|Generators__Generation)$",
            "--external-data-parquet-dir",
            external_dir_arg.as_str(),
        ],
    );

    let run_dirs = std::fs::read_dir(&external_dir)
        .expect("read external parquet root")
        .map(|entry| entry.expect("read conversion directory entry").path())
        .collect::<Vec<_>>();
    let [run_dir] = run_dirs.as_slice() else {
        panic!(
            "expected a single conversion directory under {}",
            external_dir.display()
        );
    };
    assert!(
        count_parquet_files(&external_dir) == 2,
        "expected external parquet files under {}",
        external_dir.display()
    );
    for (collection, property) in [("Batteries", "Load"), ("Generators", "Generation")] {
        let expected_parquet_path = run_dir
            .join("results/phase=LT/period=Interval/parent_class=System")
            .join(format!(
                "collection={collection}/property={property}/part-00000.parquet"
            ));
        assert!(
            expected_parquet_path.exists(),
            "expected external parquet file at {}",
            expected_parquet_path.display()
        );
    }

    let con = open_connection(&output_path);
    let expected_tables = vec![
        "LT__Interval__System__Batteries__Load".to_string(),
        "LT__Interval__System__Generators__Generation".to_string(),
    ];
    assert_eq!(
        fetch_table_names(&con, "data", "BASE TABLE"),
        Vec::<String>::new(),
        "external parquet mode should not materialize data base tables",
    );
    assert_eq!(
        fetch_table_names(&con, "data", "VIEW"),
        expected_tables,
        "unexpected external data view set",
    );
    assert_eq!(
        fetch_table_names(&con, "report", "VIEW"),
        expected_tables,
        "unexpected filtered report view set",
    );

    let root: String = con
        .query_row(
            "SELECT main.plexos2duckdb_external_data_root()",
            [],
            |row| row.get(0),
        )
        .expect("read external data root macro");
    assert_eq!(
        root,
        run_dir
            .canonicalize()
            .expect("canonical conversion path")
            .to_string_lossy()
            .replace('\\', "/"),
        "unexpected external data root macro value",
    );

    assert_columns_exact(
        &fetch_column_names(&con, "data", "LT__Interval__System__Generators__Generation"),
        EXPECTED_DATA_COLUMNS,
        "Hive partition labels must not leak into data views",
    );
    let (count, timestamps, generation): (i64, i64, f64) = con
        .query_row(
            "SELECT count(*), count(DISTINCT timestamp), sum(value)
             FROM report.LT__Interval__System__Generators__Generation",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .expect("query external report under conflicting Hive ancestors");
    assert_eq!((count, timestamps), (432, 144));
    assert!((generation - 18_714.0).abs() < 0.001);
}

#[test]
fn hive_scan_preserves_original_names_and_distinguishes_parent_classes() {
    let temp_dir = temp_dir();
    let output_path = temp_dir.path().join("solution.duckdb");
    run_convert_with_args(
        &fixture_dir().join("Model DAY_AHEAD Solution.zip"),
        &output_path,
        &[
            "--table-name-pattern",
            "^ST__Interval__((System|Generator)__Fuels__Offtake|System__Generators__Units_Generating)$",
            "--external-data-parquet-dir",
            "external",
        ],
    );

    let con = open_connection(&output_path);
    let root: String = con
        .query_row(
            "SELECT main.plexos2duckdb_external_data_root()",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(Path::new(&root).join(
        "results/phase=ST/period=Interval/parent_class=System/collection=Generators/property=Units Generating/part-00000.parquet"
    ).is_file());
    let rows = con
        .prepare(
            "SELECT parent_class, collection, property, count(*)
         FROM read_parquet(?, hive_partitioning=true)
         WHERE phase='ST' AND period='Interval'
         GROUP BY ALL ORDER BY ALL",
        )
        .unwrap()
        .query_map([format!("{root}/results/**/*.parquet")], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            ("Generator".into(), "Fuels".into(), "Offtake".into(), 7584),
            ("System".into(), "Fuels".into(), "Offtake".into(), 432),
            (
                "System".into(),
                "Generators".into(),
                "Units Generating".into(),
                7584
            ),
        ]
    );
}

#[test]
fn convert_filters_generated_data_tables_by_pattern() {
    let fixture_name = "Model_Base_LT_Solution.zip";
    let fixture_dir = fixture_dir();
    let temp_dir = temp_dir();
    let source_path = fixture_dir.join(fixture_name);
    let output_path = generated_output_path(&temp_dir, fixture_name);

    run_convert_with_args(
        &source_path,
        &output_path,
        &[
            "--table-name-pattern",
            "^LT__Interval__System__Batteries__Generation$",
        ],
    );
    let con = open_connection(&output_path);

    let expected_tables = vec!["LT__Interval__System__Batteries__Generation".to_string()];
    assert_eq!(
        fetch_table_names(&con, "data", "BASE TABLE"),
        expected_tables,
        "unexpected filtered data table set",
    );
    assert_eq!(
        fetch_table_names(&con, "report", "VIEW"),
        expected_tables,
        "unexpected filtered report view set",
    );

    let count: i64 = con
        .query_row(
            "SELECT COUNT(*) FROM data.\"LT__Interval__System__Batteries__Generation\"",
            [],
            |row| row.get(0),
        )
        .expect("count filtered data table rows");
    assert_eq!(count, 144, "unexpected filtered data row count");
}

#[test]
fn lt_solution_preserves_observed_table_shapes() {
    let fixture_name = "Model_Base_LT_Solution.zip";
    let fixture_dir = fixture_dir();
    let temp_dir = temp_dir();
    let source_path = fixture_dir.join(fixture_name);
    let output_path = generated_output_path(&temp_dir, fixture_name);

    run_convert(&source_path, &output_path);
    let con = open_connection(&output_path);

    let processed_views = fetch_table_names(&con, "processed", "VIEW");
    assert_eq!(
        processed_views,
        vec![
            "classes".to_string(),
            "memberships".to_string(),
            "objects".to_string(),
            "properties".to_string(),
            "timestamp_block_LT__Day".to_string(),
            "timestamp_block_LT__Interval".to_string(),
            "timestamp_block_LT__Year".to_string(),
        ],
        "unexpected processed views for LT solution",
    );

    assert_columns_exact(
        &fetch_column_names(&con, "processed", "classes"),
        EXPECTED_PROCESSED_CLASSES_COLUMNS,
        "processed.classes",
    );
    assert_columns_exact(
        &fetch_column_names(&con, "processed", "memberships"),
        EXPECTED_PROCESSED_MEMBERSHIPS_COLUMNS,
        "processed.memberships",
    );
    assert_columns_exact(
        &fetch_column_names(&con, "processed", "objects"),
        EXPECTED_PROCESSED_OBJECTS_COLUMNS,
        "processed.objects",
    );
    assert_columns_exact(
        &fetch_column_names(&con, "processed", "properties"),
        EXPECTED_PROCESSED_PROPERTIES_COLUMNS,
        "processed.properties",
    );
    assert_columns_exact(
        &fetch_column_names(&con, "processed", "timestamp_block_LT__Interval"),
        EXPECTED_TIMESTAMP_BLOCK_COLUMNS,
        "processed.timestamp_block_LT__Interval",
    );

    let data_tables = fetch_table_names(&con, "data", "BASE TABLE");
    assert_eq!(data_tables.len(), 48, "unexpected LT data table count");
    for table in [
        "LT__Interval__System__Batteries__Generation",
        "LT__Interval__System__Batteries__Load",
        "LT__Interval__System__Batteries__Net_Generation",
    ] {
        assert_columns_exact(
            &fetch_column_names(&con, "data", table),
            EXPECTED_DATA_COLUMNS,
            &format!("data.{table}"),
        );
        let count: i64 = con
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM \"data\".\"{}\"",
                    table.replace('"', "\"\"")
                ),
                [],
                |row| row.get(0),
            )
            .expect("count LT data table rows");
        assert_eq!(count, 144, "unexpected row count for data.{table}");
    }

    let report_views = fetch_table_names(&con, "report", "VIEW");
    assert_eq!(report_views.len(), 48, "unexpected LT report view count");
    assert_report_view_shape(
        &con,
        "LT__Interval__System__Batteries__Generation",
        "Generation",
    );
    assert_report_view_shape(&con, "LT__Interval__System__Batteries__Load", "Load");
    assert_report_view_shape(
        &con,
        "LT__Interval__System__Batteries__Net_Generation",
        "Net_Generation",
    );
}

#[test]
fn st_solution_preserves_observed_table_shapes() {
    let fixture_name = "Model_Base_ST_Solution.zip";
    let fixture_dir = fixture_dir();
    let temp_dir = temp_dir();
    let source_path = fixture_dir.join(fixture_name);
    let output_path = generated_output_path(&temp_dir, fixture_name);

    run_convert(&source_path, &output_path);
    let con = open_connection(&output_path);

    let processed_views = fetch_table_names(&con, "processed", "VIEW");
    assert_eq!(
        processed_views,
        vec![
            "classes".to_string(),
            "memberships".to_string(),
            "objects".to_string(),
            "properties".to_string(),
            "timestamp_block_ST__Day".to_string(),
            "timestamp_block_ST__Interval".to_string(),
            "timestamp_block_ST__Year".to_string(),
        ],
        "unexpected processed views for ST solution",
    );

    assert_columns_exact(
        &fetch_column_names(&con, "processed", "timestamp_block_ST__Day"),
        EXPECTED_TIMESTAMP_BLOCK_COLUMNS,
        "processed.timestamp_block_ST__Day",
    );
    assert_columns_exact(
        &fetch_column_names(&con, "processed", "timestamp_block_ST__Interval"),
        EXPECTED_TIMESTAMP_BLOCK_COLUMNS,
        "processed.timestamp_block_ST__Interval",
    );

    let data_tables = fetch_table_names(&con, "data", "BASE TABLE");
    // The three fuel offtake periods each have a System and a Generator table.
    assert_eq!(data_tables.len(), 80, "unexpected ST data table count");
    for table in [
        "ST__Interval__System__Batteries__Generation",
        "ST__Interval__System__Batteries__Load",
        "ST__Interval__System__Batteries__Net_Generation",
    ] {
        assert_columns_exact(
            &fetch_column_names(&con, "data", table),
            EXPECTED_DATA_COLUMNS,
            &format!("data.{table}"),
        );
        let count: i64 = con
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM \"data\".\"{}\"",
                    table.replace('"', "\"\"")
                ),
                [],
                |row| row.get(0),
            )
            .expect("count ST data table rows");
        assert_eq!(count, 24, "unexpected row count for data.{table}");
    }

    let report_views = fetch_table_names(&con, "report", "VIEW");
    assert_eq!(report_views.len(), 80, "unexpected ST report view count");
    assert_report_view_shape(
        &con,
        "ST__Interval__System__Batteries__Generation",
        "Generation",
    );
    assert_report_view_shape(&con, "ST__Interval__System__Batteries__Load", "Load");
    assert_report_view_shape(
        &con,
        "ST__Interval__System__Batteries__Net_Generation",
        "Net_Generation",
    );
}

#[test]
fn extracted_xml_matches_zip_period_data() -> color_eyre::Result<()> {
    let temp = temp_dir();
    let zip = fixture_dir().join("Model_Base_Solution.zip");
    zip::ZipArchive::new(std::fs::File::open(&zip)?)?.extract(temp.path())?;
    let xml = temp.path().join("Model Base Solution.xml");
    let zip_db = temp.path().join("from_zip.duckdb");
    let xml_db = temp.path().join("from_xml.duckdb");
    run_convert(&zip, &zip_db);
    run_convert(&xml, &xml_db);

    let expected = open_connection(&zip_db);
    let actual = open_connection(&xml_db);
    assert_eq!(
        fetch_metadata(&actual)["plexos_file"],
        xml.to_string_lossy()
    );
    let tables = fetch_table_names(&expected, "data", "BASE TABLE");
    assert_eq!(tables.len(), 43);
    assert_eq!(fetch_table_names(&actual, "data", "BASE TABLE"), tables);
    for table in tables {
        let rows = |con: &Connection| -> duckdb::Result<Vec<(i64, i64, f64)>> {
            con.prepare(&format!(
                "SELECT key_id, block_id, value FROM data.\"{table}\" ORDER BY ALL"
            ))?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect()
        };
        assert_eq!(rows(&actual)?, rows(&expected)?, "data.{table}");
    }
    Ok(())
}

#[test]
fn base_solution_preserves_observed_table_shapes() {
    let fixture_name = "Model_Base_Solution.zip";
    let fixture_dir = fixture_dir();
    let temp_dir = temp_dir();
    let source_path = fixture_dir.join(fixture_name);
    let output_path = generated_output_path(&temp_dir, fixture_name);

    run_convert(&source_path, &output_path);
    let con = open_connection(&output_path);

    let processed_views = fetch_table_names(&con, "processed", "VIEW");
    assert_eq!(
        processed_views,
        vec![
            "classes".to_string(),
            "memberships".to_string(),
            "objects".to_string(),
            "properties".to_string(),
            "timestamp_block_ST__Day".to_string(),
            "timestamp_block_ST__Interval".to_string(),
        ],
        "unexpected processed views for base solution",
    );

    assert_columns_exact(
        &fetch_column_names(&con, "processed", "classes"),
        EXPECTED_PROCESSED_CLASSES_COLUMNS,
        "processed.classes",
    );
    assert_columns_exact(
        &fetch_column_names(&con, "processed", "timestamp_block_ST__Interval"),
        EXPECTED_TIMESTAMP_BLOCK_COLUMNS,
        "processed.timestamp_block_ST__Interval",
    );

    let data_tables = fetch_table_names(&con, "data", "BASE TABLE");
    assert_eq!(data_tables.len(), 43, "unexpected base data table count");
    for table in [
        "ST__Day__System__Batteries__Generation",
        "ST__Day__System__Batteries__Load",
        "ST__Day__System__Batteries__Net_Generation",
    ] {
        assert_columns_exact(
            &fetch_column_names(&con, "data", table),
            EXPECTED_DATA_COLUMNS,
            &format!("data.{table}"),
        );
        let count: i64 = con
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM \"data\".\"{}\"",
                    table.replace('"', "\"\"")
                ),
                [],
                |row| row.get(0),
            )
            .expect("count base data table rows");
        assert_eq!(count, 1, "unexpected row count for data.{table}");
    }

    let report_views = fetch_table_names(&con, "report", "VIEW");
    assert_eq!(report_views.len(), 43, "unexpected base report view count");
    assert_report_view_shape(&con, "ST__Day__System__Batteries__Generation", "Generation");
    assert_report_view_shape(&con, "ST__Day__System__Batteries__Load", "Load");
    assert_report_view_shape(
        &con,
        "ST__Interval__System__Regions__Unserved_Energy",
        "Unserved_Energy",
    );
}

#[test]
fn mid_year_horizon_reports_timestamps_for_every_period() {
    // Interval IDs start at 2185 here, past every day, month, and year ID.
    let fixture_name = "Model Q2 Week1 DA Solution.zip";
    let fixture_dir = fixture_dir();
    let temp_dir = temp_dir();
    let source_path = fixture_dir.join(fixture_name);
    let output_path = generated_output_path(&temp_dir, fixture_name);

    run_convert(&source_path, &output_path);
    let con = open_connection(&output_path);

    let report_tables = con
        .prepare("SELECT table_name FROM processed.result_tables ORDER BY table_name")
        .expect("prepare result table query")
        .query_map([], |row| row.get::<_, String>(0))
        .expect("run result table query")
        .collect::<std::result::Result<Vec<_>, _>>()
        .expect("collect result table names");
    let tables_without_timestamps = report_tables
        .iter()
        .filter(|table| {
            let missing: i64 = con
                .query_row(
                    &format!(
                        "SELECT COUNT(*) FROM \"report\".\"{}\" WHERE timestamp IS NULL",
                        table.replace('"', "\"\"")
                    ),
                    [],
                    |row| row.get(0),
                )
                .expect("count report rows without timestamps");
            missing > 0
        })
        .collect::<Vec<_>>();
    assert!(
        tables_without_timestamps.is_empty(),
        "report views with NULL timestamps: {tables_without_timestamps:?}"
    );

    // Day and month values are zero-padded from January, so the nonzero values show where each
    // period type places the simulated week.
    for (table, first_date, last_date) in [
        (
            "ST__Interval__System__Fuels__Cost",
            "2024-04-01",
            "2024-04-07",
        ),
        ("ST__Day__System__Fuels__Cost", "2024-04-01", "2024-04-07"),
        ("ST__Month__System__Fuels__Cost", "2024-04-01", "2024-04-01"),
    ] {
        let dates: (String, String) = con
            .query_row(
                &format!(
                    "SELECT MIN(timestamp)::DATE::VARCHAR, MAX(timestamp)::DATE::VARCHAR
                     FROM \"report\".\"{table}\"
                     WHERE value <> 0"
                ),
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("read dates of nonzero report values");
        assert_eq!(
            dates,
            (first_date.to_string(), last_date.to_string()),
            "unexpected dates for nonzero values in report.{table}"
        );
    }
}

fn run_convert_output(input: &Path, output: &Path, extra_args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_plexos2duckdb"))
        .arg("convert")
        .arg("--input")
        .arg(input)
        .arg("--output")
        .arg(output)
        .arg("--no-progress-bar")
        .args(extra_args)
        .output()
        .expect("run plexos2duckdb convert")
}

fn assert_convert_rejects_source_output(input: &Path, output: &Path, source: &Path) {
    let original = std::fs::read(source).expect("read source");
    for extra_args in [&["--force"][..], &[][..]] {
        let result = run_convert_output(input, output, extra_args);
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(
            !result.status.success(),
            "convert {} -> {} {extra_args:?} must fail",
            input.display(),
            output.display()
        );
        assert!(
            stderr.contains("refers to the input file")
                || (extra_args.is_empty() && stderr.contains("already exists")),
            "unexpected stderr for {} {extra_args:?}:\n{stderr}",
            output.display()
        );
        assert_eq!(
            std::fs::read(source).expect("read source"),
            original,
            "source must be untouched"
        );
    }
}

#[test]
fn convert_force_never_replaces_its_own_input() {
    let temp_dir = temp_dir();
    let fixture_name = "Model_Base_Solution.zip";
    let source_path = temp_dir.path().join(fixture_name);
    std::fs::copy(fixture_dir().join(fixture_name), &source_path).expect("copy solution fixture");

    // Explicit input file and an input chosen from its folder.
    assert_convert_rejects_source_output(&source_path, &source_path, &source_path);
    assert_convert_rejects_source_output(temp_dir.path(), &source_path, &source_path);
    let dotted = temp_dir.path().join(".").join(fixture_name);
    assert_convert_rejects_source_output(&source_path, &dotted, &source_path);

    // Sidecars read during conversion are inputs too.
    let run_stats = temp_dir.path().join("runstats.json");
    std::fs::write(&run_stats, "{}").expect("write runstats");
    assert_convert_rejects_source_output(&source_path, &run_stats, &run_stats);

    #[cfg(unix)]
    {
        let alias_dir = tempfile::TempDir::new().expect("create alias dir");
        let symlink = alias_dir.path().join("alias.zip");
        std::os::unix::fs::symlink(&source_path, &symlink).expect("create symlink");
        // Output through a symlink to the input, and input through a symlink to the output.
        assert_convert_rejects_source_output(&source_path, &symlink, &source_path);
        assert_convert_rejects_source_output(&symlink, &source_path, &source_path);
        let hard_link = alias_dir.path().join("hardlink.duckdb");
        std::fs::hard_link(&source_path, &hard_link).expect("create hard link");
        assert_convert_rejects_source_output(&source_path, &hard_link, &source_path);
    }

    // Distinct outputs still work, including replacing an existing file with --force.
    let output_path = generated_output_path(&temp_dir, fixture_name);
    std::fs::write(&output_path, b"stale").expect("write stale output");
    run_convert_with_args(&source_path, &output_path, &["--force"]);
    assert_database_basics(&output_path, &source_path);
}

fn run_convert_expect_failure(args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_plexos2duckdb"))
        .arg("convert")
        .args(args)
        .arg("--no-progress-bar")
        .output()
        .expect("run plexos2duckdb convert");
    assert!(
        !output.status.success(),
        "conversion unexpectedly succeeded for {args:?}"
    );
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn assert_report_matches_data(con: &Connection, catalog: &str) {
    let prefix = if catalog.is_empty() {
        String::new()
    } else {
        format!("\"{catalog}\".")
    };
    let table: String = con
        .query_row(
            &format!("SELECT min(table_name) FROM {prefix}processed.result_tables"),
            [],
            |row| row.get(0),
        )
        .expect("query result catalog");
    let (report_rows, data_rows): (i64, i64) = con
        .query_row(
            &format!(
                "SELECT (SELECT count(*) FROM {prefix}report.\"{table}\"),
                        (SELECT count(*) FROM {prefix}data.\"{table}\")"
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap_or_else(|err| panic!("query {prefix}report.{table}: {err}"));
    assert!(data_rows > 0, "{prefix}data.{table} is empty");
    assert_eq!(report_rows, data_rows, "{prefix}report.{table} row count");
}

#[test]
fn convert_rejects_output_names_that_shadow_generated_schemas() {
    let source_path = fixture_dir().join("Model_Base_ST_Solution.zip");
    let temp_dir = temp_dir();
    // DuckDB names the catalog after the file name up to the first dot, case-insensitively.
    for name in [
        "data.duckdb",
        "RAW.duckdb",
        "processed.v1.duckdb",
        "Report.db",
        "raw",
    ] {
        let output_path = temp_dir.path().join(name);
        let stderr = run_convert_expect_failure(&[
            "--input",
            source_path.to_str().expect("fixture path utf8"),
            "--output",
            output_path.to_str().expect("output path utf8"),
        ]);
        assert!(
            stderr.contains("Unsupported DuckDB output file name") && stderr.contains("--output"),
            "unexpected error for {name}:\n{stderr}"
        );
    }

    // The default output name comes from the input name, so it is checked the same way.
    let source_copy = temp_dir.path().join("data.zip");
    std::fs::copy(&source_path, &source_copy).expect("copy fixture");
    let stderr =
        run_convert_expect_failure(&["--input", source_copy.to_str().expect("fixture path utf8")]);
    assert!(
        stderr.contains("\"data.duckdb\""),
        "unexpected error for default output:\n{stderr}"
    );

    let entries = std::fs::read_dir(temp_dir.path())
        .expect("read temp dir")
        .map(|entry| entry.expect("temp dir entry").file_name())
        .collect::<Vec<_>>();
    assert_eq!(entries, vec![std::ffi::OsString::from("data.zip")]);
}

#[test]
fn native_and_external_reports_work_when_opened_or_attached_under_any_safe_name() {
    let source_path = fixture_dir().join("Model_Base_ST_Solution.zip");
    let temp_dir = temp_dir();
    let native_path = temp_dir.path().join("main.duckdb");
    let external_path = temp_dir.path().join("external").join("main.duckdb");
    std::fs::create_dir(external_path.parent().expect("external parent"))
        .expect("create external dir");
    run_convert(&source_path, &native_path);
    run_convert_with_args(
        &source_path,
        &external_path,
        &["--external-data-parquet-dir", "parquet"],
    );

    for db_path in [&native_path, &external_path] {
        // `main` is also DuckDB's default schema, which the external views use.
        assert_report_matches_data(&open_connection(db_path), "");

        // Views must not depend on the catalog name chosen when the file is attached.
        for alias in ["plexos", "Main_Results"] {
            let con = Connection::open_in_memory().expect("open in-memory duckdb");
            con.execute_batch(&format!(
                "ATTACH '{}' AS \"{alias}\" (READ_ONLY);",
                db_path.to_str().expect("db path utf8").replace('\'', "''")
            ))
            .expect("attach generated database");
            assert_report_matches_data(&con, alias);
        }
    }
}
