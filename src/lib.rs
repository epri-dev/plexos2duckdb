#![doc = include_str!("../README.md")]

#[path = "database/database.rs"]
mod database;
#[path = "solution/solution.rs"]
mod solution;
pub mod utils;

pub use database::{DuckdbBuilder, ProgressEvent, validate_duckdb_output_path};
pub use solution::SolutionDataset;
