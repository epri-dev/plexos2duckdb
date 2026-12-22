use color_eyre::{Result, eyre::eyre};
use serde::Serialize;

use super::{InspectArgs, OutputFormat, print_json};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct DatabaseMetadata {
    database: String,
    converter_version: String,
    source_file: String,
    model_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct TableInventoryRow {
    schema: String,
    table: String,
    kind: String,
    row_count: String,
}

#[derive(Debug, Serialize)]
struct InspectJsonOutput {
    metadata: DatabaseMetadata,
    inventory: Vec<TableInventoryRow>,
}

pub(super) fn inspect_database(args: InspectArgs) -> Result<()> {
    if !args.input.exists() {
        return Err(eyre!(
            "DuckDB file does not exist: {}",
            args.input.display()
        ));
    }
    let config = duckdb::Config::default().access_mode(duckdb::AccessMode::ReadOnly)?;
    let con = duckdb::Connection::open_with_flags(&args.input, config)?;
    let mut metadata = load_database_metadata(&con)?;
    metadata.database = args.input.display().to_string();
    let inventory = load_table_inventory(&con)?;

    if args.format_diagnostics == OutputFormat::Json {
        return print_json(&InspectJsonOutput {
            metadata,
            inventory,
        });
    }

    println!("Metadata");
    print_table(
        ["field", "value"],
        &[
            ["database", &metadata.database],
            ["converter version", &metadata.converter_version],
            ["source file", &metadata.source_file],
            ["model name", &metadata.model_name],
        ],
    );
    println!();
    println!("Inventory");
    let inventory_rows = inventory
        .iter()
        .map(|row| {
            [
                row.schema.as_str(),
                row.table.as_str(),
                row.kind.as_str(),
                row.row_count.as_str(),
            ]
        })
        .collect::<Vec<_>>();
    print_table(["schema", "table", "kind", "row_count"], &inventory_rows);
    Ok(())
}

fn quote_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn metadata_value(
    metadata: &std::collections::HashMap<String, String>,
    key: &str,
) -> Result<String> {
    metadata
        .get(key)
        .cloned()
        .ok_or_else(|| eyre!("Missing metadata key in main.plexos2duckdb: {key}"))
}

fn load_database_metadata(con: &duckdb::Connection) -> Result<DatabaseMetadata> {
    let mut stmt = con.prepare("SELECT key, value FROM main.plexos2duckdb")?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?.unwrap_or_default(),
        ))
    })?;

    let mut metadata = std::collections::HashMap::new();
    for row in rows {
        let (key, value) = row?;
        metadata.insert(key, value);
    }

    Ok(DatabaseMetadata {
        database: String::new(),
        converter_version: metadata_value(&metadata, "plexos2duckdb_version")?,
        source_file: metadata_value(&metadata, "plexos_file")?,
        model_name: metadata_value(&metadata, "model_name")?,
    })
}

fn load_table_inventory(con: &duckdb::Connection) -> Result<Vec<TableInventoryRow>> {
    let mut stmt = con.prepare(
        "
        SELECT table_schema, table_name, table_type
        FROM information_schema.tables
        WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
        ORDER BY table_schema, table_name
        ",
    )?;
    let tables = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;

    let mut inventory = Vec::new();
    for table in tables {
        let (schema, table_name, table_type) = table?;
        let kind = if table_type == "BASE TABLE" {
            "table"
        } else {
            "view"
        }
        .to_string();
        let row_count = if table_type == "BASE TABLE" {
            let sql = format!(
                "SELECT COUNT(*) FROM {}.{}",
                quote_ident(&schema),
                quote_ident(&table_name)
            );
            let count: i64 = con.query_row(&sql, [], |row| row.get(0))?;
            count.to_string()
        } else {
            "-".to_string()
        };
        inventory.push(TableInventoryRow {
            schema,
            table: table_name,
            kind,
            row_count,
        });
    }

    Ok(inventory)
}

fn print_table<const N: usize>(headers: [&str; N], rows: &[[&str; N]]) {
    let mut widths = headers.map(console::measure_text_width);
    for row in rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(console::measure_text_width(cell));
        }
    }

    for row in std::iter::once(&headers).chain(rows) {
        for (column, cell) in row.iter().enumerate() {
            if column > 0 {
                print!("  ");
            }
            if column + 1 == N {
                print!("{cell}");
            } else {
                print!(
                    "{}",
                    console::pad_str(cell, widths[column], console::Alignment::Left, None)
                );
            }
        }
        println!();
    }
}
