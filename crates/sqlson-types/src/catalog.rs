//! The interface through which the rest of the engine sees tables.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use crate::batch::Batch;
use crate::error::Result;
use crate::schema::Schema;

/// A stream of columnar batches.
///
/// Operators pull one batch at a time, never one row at a time.
pub trait BatchStream: Iterator<Item = Result<Batch>> + Send {}

impl<T> BatchStream for T where T: Iterator<Item = Result<Batch>> + Send {}

/// An opaque predicate hint attached to a [`ScanRequest`].
///
/// The executor currently stores the bound filter expressions as an opaque
/// payload so storage can inspect them in a future release without coupling
/// `sqlson-types` to the planner. Catalogs that do not push down predicates
/// can ignore it.
#[derive(Clone)]
pub struct ScanPredicate {
    payload: Arc<dyn Any + Send + Sync>,
}

impl ScanPredicate {
    /// Wraps a predicate payload, typically the executor's bound filters.
    pub fn new<T>(payload: T) -> Self
    where
        T: Any + Send + Sync,
    {
        Self {
            payload: Arc::new(payload),
        }
    }

    /// Borrows the payload as `T` when it was created with that type.
    #[must_use]
    pub fn downcast_ref<T: Any>(&self) -> Option<&T> {
        self.payload.as_ref().downcast_ref::<T>()
    }
}

impl fmt::Debug for ScanPredicate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ScanPredicate(<opaque>)")
    }
}

/// A request for [`Catalog::scan_with`].
///
/// Only `projection` is required. The predicate, limit and statistics fields
/// are hints: catalogs that do not implement them ignore them in the default
/// [`Catalog::scan_with`] implementation, which delegates to
/// [`Catalog::scan`].
#[derive(Debug, Clone, Default)]
pub struct ScanRequest {
    /// Column indices to decode, as for [`Catalog::scan`].
    pub projection: Vec<usize>,
    /// Optional predicate hint attached by the executor.
    pub predicate: Option<ScanPredicate>,
    /// Optional maximum number of rows the caller expects to read.
    pub limit: Option<usize>,
    /// Hint that the caller can use column statistics if available.
    pub statistics: bool,
}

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
    ///
    /// Predicate pushdown is currently a logical-plan decision: filters
    /// attached to a scan are evaluated by the executor's filter stream over
    /// the batches returned here. Storage implementations only need to honor
    /// the projection. The richer [`Catalog::scan_with`] request is the
    /// backward-compatible seam for future predicate, limit and statistics
    /// pushdown.
    fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>>;

    /// Scans `table` using `request`.
    ///
    /// The default implementation delegates to [`Catalog::scan`] with
    /// `request.projection`, ignoring predicate, limit and statistics hints.
    /// Existing catalogs therefore keep working unchanged, while catalogs can
    /// override this method as storage-side pushdown is added.
    fn scan_with(&self, table: &str, request: &ScanRequest) -> Result<Box<dyn BatchStream>> {
        self.scan(table, &request.projection)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use std::sync::Mutex;

    use crate::batch::Batch;
    use crate::schema::Schema;

    struct RecordingCatalog {
        projection: Mutex<Vec<usize>>,
    }

    impl Catalog for RecordingCatalog {
        fn table_schema(&self, _table: &str) -> Result<Arc<Schema>> {
            Ok(Arc::new(Schema::empty()))
        }

        fn table_names(&self) -> Result<Vec<String>> {
            Ok(vec!["t".to_string()])
        }

        fn scan(&self, _table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>> {
            *self.projection.lock().unwrap() = projection.to_vec();
            Ok(Box::new(std::iter::empty::<Result<Batch>>()))
        }
    }

    #[test]
    fn scan_with_delegates_to_scan_by_default() {
        let catalog = RecordingCatalog {
            projection: Mutex::new(Vec::new()),
        };
        let request = ScanRequest {
            projection: vec![0, 2],
            predicate: Some(ScanPredicate::new(42u8)),
            limit: Some(5),
            statistics: true,
        };
        assert_eq!(
            request
                .predicate
                .as_ref()
                .and_then(|predicate| predicate.downcast_ref::<u8>()),
            Some(&42)
        );
        let mut stream = catalog.scan_with("t", &request).unwrap();
        assert!(stream.next().is_none());
        assert_eq!(*catalog.projection.lock().unwrap(), vec![0, 2]);
    }
}
