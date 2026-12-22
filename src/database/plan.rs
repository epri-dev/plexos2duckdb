use color_eyre::{Result, eyre::eyre};

use crate::solution::{ResultGroup, SERIES_CHUNK_VALUES, SolutionDataset};

#[derive(Debug, Clone)]
pub(super) struct DataTableWritePlan {
    pub(super) table_name: String,
    pub(super) index_ids: Vec<usize>,
    pub(super) estimated_values: u128,
}

impl SolutionDataset {
    pub(super) fn build_data_table_plans(
        &self,
        data_tables: &[&ResultGroup],
    ) -> Result<Vec<DataTableWritePlan>> {
        let mut plans = Vec::with_capacity(data_tables.len());
        for table in data_tables {
            let mut estimated_values = 0u128;
            for index_id in &table.index_ids {
                let length = self.key_index(*index_id)?.length;
                estimated_values = estimated_values
                    .checked_add(u128::from(length))
                    .ok_or_else(|| {
                        eyre!(
                            "Estimated workload overflow for table '{}' while planning data writes",
                            table.name
                        )
                    })?;
            }

            plans.push(DataTableWritePlan {
                table_name: table.name.clone(),
                index_ids: table.index_ids.clone(),
                estimated_values,
            });
        }

        plans.sort_by(|a, b| {
            b.estimated_values
                .cmp(&a.estimated_values)
                .then_with(|| b.index_ids.len().cmp(&a.index_ids.len()))
                .then_with(|| a.table_name.cmp(&b.table_name))
        });
        Ok(plans)
    }

    pub(super) fn resolve_data_write_threads(
        total_tasks: usize,
        configured_threads: Option<usize>,
    ) -> usize {
        const MAX_AUTO_DATA_WRITE_THREADS: usize = 8;

        match configured_threads {
            Some(threads) => threads.max(1).min(total_tasks),
            None => std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
                .min(MAX_AUTO_DATA_WRITE_THREADS)
                .min(total_tasks),
        }
    }

    pub(super) fn partition_data_table_plans(
        &self,
        plans: Vec<DataTableWritePlan>,
        worker_count: usize,
    ) -> Result<Vec<DataTableWritePlan>> {
        if worker_count == 0 {
            return Err(eyre!("Data write worker count must be positive"));
        }
        let total_values = plans.iter().try_fold(0u128, |total, plan| {
            total
                .checked_add(plan.estimated_values)
                .ok_or_else(|| eyre!("Estimated data write workload overflow"))
        })?;
        const PARTITIONS_PER_WORKER: u128 = 4;
        const MAX_PARTITION_VALUES: u128 = 16_000_000;
        let target_values = total_values
            .div_ceil(worker_count as u128 * PARTITIONS_PER_WORKER)
            .clamp(u128::from(SERIES_CHUNK_VALUES), MAX_PARTITION_VALUES);
        let mut partitions = Vec::new();
        for plan in plans {
            if plan.estimated_values <= target_values || plan.index_ids.len() < 2 {
                partitions.push(plan);
                continue;
            }
            let mut index_ids = Vec::new();
            let mut estimated_values = 0u128;
            for index_id in plan.index_ids {
                let length = u128::from(self.key_index(index_id)?.length);
                if !index_ids.is_empty() && estimated_values + length > target_values {
                    partitions.push(DataTableWritePlan {
                        table_name: plan.table_name.clone(),
                        index_ids: std::mem::take(&mut index_ids),
                        estimated_values,
                    });
                    estimated_values = 0;
                }
                estimated_values += length;
                index_ids.push(index_id);
            }
            partitions.push(DataTableWritePlan {
                table_name: plan.table_name,
                index_ids,
                estimated_values,
            });
        }
        Ok(partitions)
    }

    pub(super) fn planned_data_rows(plans: &[DataTableWritePlan]) -> Result<u64> {
        plans.iter().try_fold(0u64, |total, plan| {
            let rows = u64::try_from(plan.estimated_values)
                .map_err(|_| eyre!("Row count exceeds u64 for table '{}'", plan.table_name))?;
            total
                .checked_add(rows)
                .ok_or_else(|| eyre!("Total data row count exceeds u64"))
        })
    }

    pub(super) fn partition_period(&self, plan: &DataTableWritePlan) -> Result<i64> {
        let first = plan
            .index_ids
            .first()
            .ok_or_else(|| eyre!("No key indexes for '{}'", plan.table_name))?;
        Ok(self.key_index(*first)?.period_type_id)
    }
}
