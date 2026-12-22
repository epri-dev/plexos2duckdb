//! Build the result catalog and SQL views.

use color_eyre::Result;

use super::{quote_ident, sql_string_literal};
use crate::solution::{ResultGroup, SolutionDataset};

pub(super) fn populate_result_tables(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
    data_tables: &[&ResultGroup],
) -> Result<()> {
    con.execute_batch(
        "CREATE TABLE processed.result_tables (
                table_name VARCHAR PRIMARY KEY,
                report_path VARCHAR[] NOT NULL,
                phase_id BIGINT NOT NULL,
                phase VARCHAR NOT NULL,
                period_type_id BIGINT NOT NULL,
                period VARCHAR NOT NULL,
                parent_class_id BIGINT NOT NULL,
                parent_class VARCHAR NOT NULL,
                child_class_id BIGINT NOT NULL,
                child_class VARCHAR NOT NULL,
                collection_id BIGINT NOT NULL,
                collection VARCHAR NOT NULL,
                property_id BIGINT NOT NULL,
                property VARCHAR NOT NULL,
                is_summary BOOLEAN NOT NULL
            );",
    )?;

    let mut appender = con.appender_to_db("result_tables", "processed")?;
    for table in data_tables {
        let key = table.key;
        // Store the path separately so readers never need to parse a SQL identifier.
        let report_path = duckdb::types::Value::List(
            table
                .report_path
                .iter()
                .cloned()
                .map(duckdb::types::Value::Text)
                .collect(),
        );
        appender.append_row(duckdb::params![
            table.name,
            report_path,
            key.phase.id(),
            key.phase.name(),
            key.period_type_id,
            dataset.period_name(key.period_type_id),
            table.parent_class_id,
            table.parent_class,
            table.child_class_id,
            table.child_class,
            key.collection_id,
            table.collection,
            key.property_id,
            table.property,
            key.is_summary,
        ])?;
    }
    appender.flush()?;
    Ok(())
}

pub(super) fn create_report_views(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
    data_tables: &[&ResultGroup],
) -> Result<()> {
    con.execute_batch("CREATE SCHEMA IF NOT EXISTS report;")?;

    for table in data_tables {
        let phase_id = table.key.phase.id();
        let phase_name = table.key.phase.name();
        let period_name = dataset.period_name(table.key.period_type_id);
        let table_ident = quote_ident(&table.name);
        let [.., property_segment] = &table.report_path;
        let property_name = sql_string_literal(property_segment);
        let timestamp_block_name = format!("{phase_name}__{period_name}");
        let (timestamp_select, timestamp_join, timestamp_order) = if dataset
            .timestamp_block
            .contains_key(timestamp_block_name.as_str())
        {
            (
                "p.datetime AS timestamp,
                  p.interval_length AS interval_length,"
                    .to_string(),
                format!(
                    "LEFT JOIN processed.timestamp_block_{timestamp_block_name} p ON d.block_id = p.block_id"
                ),
                "p.datetime",
            )
        } else {
            (
                "NULL::TIMESTAMP AS timestamp,
                  NULL::BIGINT AS interval_length,"
                    .to_string(),
                String::new(),
                "d.block_id",
            )
        };
        // System is a parent too, so consumers can use the same columns in every report.
        con.execute_batch(&format!(
            "
                CREATE VIEW report.{table_ident} AS SELECT
                  d.band_id AS band,
                  s.sample_name,
                  m.parent_name,
                  m.child_name,
                  m.child_category AS category,
                  {timestamp_select}
                  '{property_name}' AS property,
                  d.value AS value,
                  pr.unit AS unit,
                  FROM
                    data.{table_ident} d
                    LEFT JOIN (
                      SELECT sample_id, sample_name
                      FROM raw.samples
                      QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY sample_id
                        ORDER BY sample_phase_id = {phase_id} DESC, sample_phase_id
                      ) = 1
                    ) s ON d.sample_id = s.sample_id
                    LEFT JOIN processed.memberships m ON d.membership_id = m.membership_id
                    {timestamp_join}
                    LEFT JOIN raw.keys k ON d.key_id = k.key_id
                    LEFT JOIN processed.properties pr ON k.property_id = pr.property_id AND k.is_summary = pr.is_summary
                  ORDER BY
                    d.band_id,
                    s.sample_id,
                    m.membership_id,
                    {timestamp_order}
                  ;
                  ",
        ))?;
    }

    Ok(())
}

pub(super) fn create_processed_views(
    dataset: &SolutionDataset,
    con: &mut duckdb::Connection,
) -> Result<()> {
    con.execute_batch("CREATE SCHEMA IF NOT EXISTS processed;")?;

    // Interval blocks have one row per interval, grouped by phase period; other blocks
    // already have one row per period, so one aggregation serves both.
    for name in dataset.timestamp_block.keys() {
        con.execute_batch(&format!(
            "
                CREATE VIEW processed.timestamp_block_{name} AS
                  SELECT
                      block_id,
                      MIN(datetime) AS datetime,
                      COUNT(*) AS interval_length
                  FROM
                      raw.timestamp_block_{name}
                  GROUP BY
                      block_id;
                ",
        ))?;
    }

    con.execute_batch(
        "

        CREATE VIEW processed.classes AS
          SELECT
            c.class_id,
            c.name AS class,
            cg.name AS class_group
          FROM raw.classes c
          LEFT JOIN raw.class_groups cg
            ON c.class_group_id = cg.class_group_id;

        CREATE VIEW processed.objects AS
          SELECT
            o.object_id AS id,
            o.name AS name,
            cat.name AS category,
            c.class_group AS class_group,
            c.class AS class
          FROM raw.objects o
          JOIN processed.classes c
            ON o.class_id = c.class_id
          JOIN raw.categories cat
            ON o.category_id = cat.category_id;

        CREATE VIEW processed.properties AS
            SELECT
              p.property_id,
              false AS is_summary,
              c.name AS collection,
              p.name AS property,
              u.unit_name AS unit,
            FROM raw.properties p
            LEFT JOIN raw.collections c
              ON p.collection_id = c.collection_id
            LEFT JOIN raw.units u
              ON p.unit_id = u.unit_id
          UNION ALL
            SELECT
              p.property_id,
              true AS is_summary,
              c.name AS collection,
              p.summary_name AS property,
              u.unit_name AS unit,
            FROM raw.properties p
            LEFT JOIN raw.collections c
              ON p.collection_id = c.collection_id
            LEFT JOIN raw.units u
              ON p.summary_unit_id = u.unit_id;

        CREATE VIEW processed.memberships AS
          SELECT
            m.membership_id membership_id,
            m.parent_id parent_id,
            m.child_id child_id,
            c.name collection,
            p.name parent_name,
            p.class parent_class,
            p.class_group parent_group,
            p.category parent_category,
            ch.name child_name,
            ch.class child_class,
            ch.class_group child_group,
            ch.category child_category,
            m.kind kind,
          FROM raw.memberships m
          JOIN raw.collections c
            ON c.collection_id = m.collection_id
          JOIN processed.objects p
            ON p.id = m.parent_id
          JOIN processed.objects ch
            ON ch.id = m.child_id
          ",
    )?;

    Ok(())
}
