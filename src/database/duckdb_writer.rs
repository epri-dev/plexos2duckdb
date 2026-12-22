use std::{
    mem::MaybeUninit,
    sync::{Arc, Mutex, Weak},
};

use color_eyre::{Result, eyre::eyre};
use duckdb::{core, vtab};

use super::{data::RowProgress, plan::DataTableWritePlan, quote_ident};
use crate::solution::{MaterializedPeriodDataFiles, PeriodData, ResultSeries, SolutionDataset};

impl SolutionDataset {
    pub(super) fn create_data_table(
        &self,
        con: &mut duckdb::Connection,
        plan: &DataTableWritePlan,
    ) -> Result<()> {
        let vector_size = con.query_row(
            "SELECT current_setting('standard_vector_size')",
            [],
            |row| row.get::<_, u64>(0),
        )?;
        let mut metadata_compression = "USING COMPRESSION rle";
        let mut block_id_compression = "USING COMPRESSION bitpacking";
        for index_id in &plan.index_ids {
            if self.key_index(*index_id)?.length < vector_size {
                metadata_compression = "";
                block_id_compression = "";
                break;
            }
        }
        let table_ident = quote_ident(&plan.table_name);
        con.execute_batch(&format!(
            r#"
            CREATE TABLE data.{table_ident} (
              key_id BIGINT {metadata_compression},
              sample_id BIGINT {metadata_compression},
              band_id BIGINT {metadata_compression},
              membership_id BIGINT {metadata_compression},
              block_id BIGINT {block_id_compression},
              value DOUBLE
            )
        "#
        ))?;
        Ok(())
    }
}

// A worker runs one INSERT at a time. The database catalog is shared by all
// connections, so each worker registers its own private, single-use input slot.
type Pending = Mutex<Option<Cursor>>;

pub(super) struct Writer {
    connection: duckdb::Connection,
    function: String,
    pending: Arc<Pending>,
}

impl Writer {
    pub(super) fn new(connection: &duckdb::Connection, id: usize) -> Result<Self> {
        let function = format!("__plexos2duckdb_scan_{id}");
        let pending = Arc::new(Pending::default());
        // A failed bind must not leave the database holding a BIN handle or
        // a progress sender while the main thread waits for the channel to close.
        connection.register_table_function_with_extra_info::<Scan, _>(
            &function,
            &Arc::downgrade(&pending),
        )?;
        Ok(Self {
            connection: connection.try_clone()?,
            function,
            pending,
        })
    }

    pub(super) fn insert(
        &mut self,
        dataset: &SolutionDataset,
        plan: &DataTableWritePlan,
        prepared: Option<&MaterializedPeriodDataFiles>,
        progress: RowProgress,
    ) -> Result<()> {
        let period = dataset.partition_period(plan)?;
        let series = plan
            .index_ids
            .iter()
            .map(|&index| dataset.data_series(index, period))
            .collect::<Result<Vec<_>>>()?;
        let cursor = Cursor {
            source: dataset.open_period_data(period, prepared)?,
            series: series.into_iter(),
            offset: 0,
            buffer: Vec::new(),
            unread: 0..0,
            progress,
        };
        let sql = format!(
            "INSERT INTO data.{} SELECT * FROM {}()",
            quote_ident(&plan.table_name),
            self.function,
        );
        let transaction = self.connection.transaction()?;
        *self
            .pending
            .lock()
            .map_err(|_| eyre!("BIN input lock poisoned"))? = Some(cursor);
        let inserted = transaction.execute(&sql, [])?;
        if inserted as u128 != plan.estimated_values {
            return Err(eyre!(
                "Expected {} rows for '{}', inserted {inserted}",
                plan.estimated_values,
                plan.table_name
            ));
        }
        transaction.commit()?;
        Ok(())
    }
}

struct Scan;
type Callback<T> = std::result::Result<T, Box<dyn std::error::Error>>;

impl vtab::VTab for Scan {
    type BindData = ();
    type InitData = Mutex<Cursor>;

    fn bind(info: &vtab::BindInfo) -> Callback<()> {
        for name in [
            "key_id",
            "sample_id",
            "band_id",
            "membership_id",
            "block_id",
        ] {
            info.add_result_column(name, core::LogicalTypeId::Bigint.into());
        }
        info.add_result_column("value", core::LogicalTypeId::Double.into());
        Ok(())
    }

    fn init(info: &vtab::InitInfo) -> Callback<Self::InitData> {
        // Parallelism is already partitioned across the converter's connections.
        info.set_max_threads(1);
        // SAFETY: Writer::new registers Scan with exactly Weak<Pending>. DuckDB
        // keeps this object alive for the callback. Only owned data escapes.
        let pending = unsafe { info.get_extra_info::<Weak<Pending>>().as_ref() }
            .and_then(Weak::upgrade)
            .ok_or("BIN writer no longer available")?;
        let cursor = pending
            .lock()
            .map_err(|_| "BIN input lock poisoned")?
            .take()
            .ok_or("No pending BIN partition")?;
        Ok(Mutex::new(cursor))
    }

    fn func(
        info: &vtab::TableFunctionInfo<Self>,
        output: &mut core::DataChunkHandle,
    ) -> Callback<()> {
        let mut cursor = info
            .get_init_data()
            .lock()
            .map_err(|_| "BIN cursor lock poisoned")?;
        cursor
            .fill(output)
            .map_err(|error| error.to_string().into())
    }
}

struct Cursor {
    source: PeriodData,
    series: std::vec::IntoIter<ResultSeries>,
    offset: u64,
    buffer: Vec<u8>,
    unread: std::ops::Range<usize>,
    progress: RowProgress,
}

impl Cursor {
    fn fill(&mut self, output: &mut core::DataChunkHandle) -> Result<()> {
        let [
            mut key,
            mut sample,
            mut band,
            mut membership,
            mut block,
            mut value,
        ] = std::array::from_fn(|i| output.flat_vector(i));
        // SAFETY: Scan::bind fixes the layout to five BIGINTs and one DOUBLE,
        // without projection pushdown. Each vector is borrowed exactly once.
        // The backing storage can be uninitialized until we publish the length.
        let (mut ids, blocks, values) = unsafe {
            (
                [
                    key.as_mut_slice::<MaybeUninit<i64>>(),
                    sample.as_mut_slice::<MaybeUninit<i64>>(),
                    band.as_mut_slice::<MaybeUninit<i64>>(),
                    membership.as_mut_slice::<MaybeUninit<i64>>(),
                ],
                block.as_mut_slice::<MaybeUninit<i64>>(),
                value.as_mut_slice::<MaybeUninit<f64>>(),
            )
        };
        let mut rows = 0;
        // Pack short series into the same vector. Returning zero rows would
        // tell DuckDB the entire partition ended, even for an empty series.
        while rows < values.len() {
            let Some(series) = self.series.as_slice().first() else {
                break;
            };
            if self.offset == series.value_count {
                self.series.next();
                self.offset = 0;
                continue;
            }
            if self.unread.is_empty() {
                let bytes = series.read_chunk(&self.source, self.offset, &mut self.buffer)?;
                self.unread = 0..bytes;
            }
            let count = (self.unread.len() / 8).min(values.len() - rows);
            let end = rows + count;
            let labels = [
                series.key_id,
                series.sample_id,
                series.band_id,
                series.membership_id,
            ];
            for (column, id) in ids.iter_mut().zip(labels) {
                column[rows..end].fill(MaybeUninit::new(id));
            }
            let first = series.first_block(self.offset);
            for (i, slot) in blocks[rows..end].iter_mut().enumerate() {
                slot.write(first + i as i64);
            }
            let byte_end = self.unread.start + count * 8;
            let bytes = &self.buffer[self.unread.start..byte_end];
            for (slot, decoded) in values[rows..end]
                .iter_mut()
                .zip(ResultSeries::values(bytes))
            {
                slot.write(decoded);
            }
            self.unread.start = byte_end;
            self.offset += count as u64;
            rows = end;
        }
        output.set_len(rows);
        if rows != 0 {
            self.progress.advance(rows)?;
        }
        Ok(())
    }
}
