//! The interface through which the rest of the engine sees tables.

use std::sync::Arc;

use crate::batch::Batch;
use crate::error::Result;
use crate::schema::Schema;

/// A stream of columnar batches.
///
/// Operators pull one batch at a time, never one row at a time.
pub trait BatchStream: Iterator<Item = Result<Batch>> + Send {}

impl<T> BatchStream for T where T: Iterator<Item = Result<Batch>> + Send {}

/// Read-only access to a set of named tables.
///
/// Storage implements this trait; the planner uses it for name resolution and
/// the executor uses it to scan data. Keeping the trait here lets storage and
/// execution meet without either depending on the other.
pub trait Catalog: Send + Sync {
    /// Schema of `table`, including the table name as each field's relation.
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>>;

    /// Names of all tables, sorted.
    fn table_names(&self) -> Result<Vec<String>>;

    /// Scans `table`, decoding only the columns at `projection` (indices into
    /// the schema returned by [`Catalog::table_schema`]).
    fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>>;
}
