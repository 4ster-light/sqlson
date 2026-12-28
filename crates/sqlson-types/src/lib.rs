//! Shared vocabulary for sqlson.
//!
//! This crate is the bottom of the dependency graph: it defines values,
//! schemas, errors, columnar batches and the [`Catalog`] trait through which
//! storage provides tables to the planner and executor. It depends on no
//! other sqlson crate.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod batch;
pub mod catalog;
pub mod decimal;
pub mod dictionary;
pub mod error;
pub mod io;
pub mod morsel;
pub mod schema;
pub mod selection;
pub mod temporal;
pub mod value;

pub use batch::{Array, ArrayBuilder, BATCH_SIZE, Batch, BatchBuilder};
pub use catalog::{
    BatchStream, Catalog, ColumnStatistics, ScanComparison, ScanExpr, ScanOperand, ScanPredicate,
    ScanRequest, TableStatistics,
};
pub use decimal::{DECIMAL_MAX_PRECISION, DECIMAL_MAX_SCALE, Decimal};
pub use dictionary::StringDictionary;
pub use error::{Error, Location, Result};
pub use io::{csv_quote_field, sync_directory, validate_csv_delimiter, write_atomic};
pub use morsel::{ScanMorsel, ScanMorselSource, hash_keys};
pub use schema::{Field, Schema};
pub use selection::SelectionVector;
pub use temporal::{Date, Timestamp};
pub use value::{
    DataType, Key, Value, ValueRef, canonical_float_bits, compare_values, int64_to_float64,
};
