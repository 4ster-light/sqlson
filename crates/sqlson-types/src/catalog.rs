//! The interface through which the rest of the engine sees tables.

use std::any::Any;
use std::cmp::Ordering;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use crate::batch::Batch;
use crate::error::{Error, Result};
use crate::morsel::ScanMorselSource;
use crate::schema::Schema;
use crate::value::{Value, ValueRef, compare_values};

/// A stream of columnar batches.
///
/// Operators pull one batch at a time, never one row at a time.
pub trait BatchStream: Iterator<Item = Result<Batch>> + Send {}

impl<T> BatchStream for T where T: Iterator<Item = Result<Batch>> + Send {}

/// Comparison operator used by a [`ScanExpr`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanComparison {
    /// `=`
    Eq,
    /// `<>`
    NotEq,
    /// `<`
    Lt,
    /// `<=`
    LtEq,
    /// `>`
    Gt,
    /// `>=`
    GtEq,
}

impl ScanComparison {
    /// True when `ordering` satisfies the comparison.
    #[must_use]
    pub fn matches(self, ordering: Ordering) -> bool {
        match self {
            Self::Eq => ordering == Ordering::Equal,
            Self::NotEq => ordering != Ordering::Equal,
            Self::Lt => ordering == Ordering::Less,
            Self::LtEq => ordering != Ordering::Greater,
            Self::Gt => ordering == Ordering::Greater,
            Self::GtEq => ordering != Ordering::Less,
        }
    }

    /// Reverses the operands of the comparison.
    #[must_use]
    pub fn flip(self) -> Self {
        match self {
            Self::Eq => Self::Eq,
            Self::NotEq => Self::NotEq,
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
        }
    }
}

/// One side of a [`ScanExpr`] comparison or null test.
#[derive(Debug, Clone, PartialEq)]
pub enum ScanOperand {
    /// A projected column position (an index into [`ScanRequest::projection`]).
    Column(usize),
    /// A constant value.
    Literal(Value),
}

/// A dependency-safe predicate expression for storage-side scan pushdown.
///
/// Column indices refer to positions in the projected scan schema, that is,
/// indices into [`ScanRequest::projection`] rather than the full table schema.
/// Storage can evaluate the expression against each decoded projected row with
/// [`ScanExpr::matches`]; the shared evaluation rules are identical to the
/// executor's filter semantics, including SQL three-valued logic and exact
/// mixed int/float comparisons.
#[derive(Debug, Clone, PartialEq)]
pub enum ScanExpr {
    /// A constant boolean or null predicate.
    Literal(Value),
    /// A boolean projected column; only `true` matches.
    Column(usize),
    /// Comparison between two operands.
    Compare {
        /// Comparison operator.
        op: ScanComparison,
        /// Left operand.
        left: ScanOperand,
        /// Right operand.
        right: ScanOperand,
    },
    /// SQL `IS [NOT] NULL`.
    IsNull {
        /// Tested operand.
        operand: ScanOperand,
        /// True for `IS NOT NULL`.
        negated: bool,
    },
    /// Logical conjunction.
    And {
        /// Left conjunct.
        left: Box<Self>,
        /// Right conjunct.
        right: Box<Self>,
    },
    /// Logical disjunction.
    Or {
        /// Left disjunct.
        left: Box<Self>,
        /// Right disjunct.
        right: Box<Self>,
    },
    /// Logical negation.
    Not {
        /// Negated expression.
        expr: Box<Self>,
    },
}

impl ScanExpr {
    /// Evaluates the predicate against one projected row, returning the SQL
    /// three-valued result (`None` for `NULL`).
    pub fn evaluate(&self, row: &[Value]) -> Result<Option<bool>> {
        match self {
            Self::Literal(value) => match value {
                Value::Boolean(value) => Ok(Some(*value)),
                Value::Null => Ok(None),
                other => Err(Error::type_error(format!(
                    "expected a boolean scan predicate, found {}",
                    other.data_type()
                ))),
            },
            Self::Column(index) => match row.get(*index) {
                Some(Value::Boolean(value)) => Ok(Some(*value)),
                Some(Value::Null) => Ok(None),
                Some(other) => Err(Error::type_error(format!(
                    "expected a boolean scan predicate, found {}",
                    other.data_type()
                ))),
                None => Err(Error::Internal(format!(
                    "scan predicate column index {index} is out of bounds for {} projected columns",
                    row.len()
                ))),
            },
            Self::Compare { op, left, right } => {
                let ordering = compare_values(operand_ref(left, row)?, operand_ref(right, row)?)?;
                Ok(ordering.map(|ordering| op.matches(ordering)))
            }
            Self::IsNull { operand, negated } => {
                let is_null = matches!(operand_ref(operand, row)?, ValueRef::Null);
                Ok(Some(is_null != *negated))
            }
            Self::And { left, right } => {
                let left = left.evaluate(row)?;
                let right = right.evaluate(row)?;
                Ok(match (left, right) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                })
            }
            Self::Or { left, right } => {
                let left = left.evaluate(row)?;
                let right = right.evaluate(row)?;
                Ok(match (left, right) {
                    (Some(true), _) | (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                })
            }
            Self::Not { expr } => Ok(expr.evaluate(row)?.map(|value| !value)),
        }
    }

    /// True only when the predicate evaluates to SQL `true`; `false` and
    /// `NULL` both reject the row, matching the executor's `FilterStream`.
    pub fn matches(&self, row: &[Value]) -> Result<bool> {
        Ok(self.evaluate(row)? == Some(true))
    }

    /// Checks that every column reference fits in `column_count` projected
    /// columns.
    pub fn validate_columns(&self, column_count: usize) -> Result<()> {
        match self {
            Self::Literal(_) => Ok(()),
            Self::Column(index) => validate_column(*index, column_count),
            Self::Compare { left, right, .. } => {
                validate_operand(left, column_count)?;
                validate_operand(right, column_count)
            }
            Self::IsNull { operand, .. } => validate_operand(operand, column_count),
            Self::And { left, right } | Self::Or { left, right } => {
                left.validate_columns(column_count)?;
                right.validate_columns(column_count)
            }
            Self::Not { expr } => expr.validate_columns(column_count),
        }
    }

    /// Returns `false` only when `statistics` prove that no row can satisfy
    /// the predicate. Conservatively returns `true` when statistics are
    /// missing or cannot prove impossibility.
    #[must_use]
    pub fn can_match(&self, row_count: usize, columns: &[ColumnStatistics]) -> bool {
        if row_count == 0 {
            return false;
        }
        match self {
            Self::Literal(value) => matches!(value, Value::Boolean(true)),
            Self::Column(index) => {
                let Some(stats) = columns.get(*index) else {
                    return true;
                };
                match (&stats.min, &stats.max) {
                    (None, None) => false,
                    (Some(Value::Boolean(min)), Some(Value::Boolean(max))) => *min || *max,
                    _ => true,
                }
            }
            Self::Compare { op, left, right } => {
                let (column_index, literal, op) = match (left, right) {
                    (ScanOperand::Column(index), ScanOperand::Literal(value)) => {
                        (*index, value, *op)
                    }
                    (ScanOperand::Literal(value), ScanOperand::Column(index)) => {
                        (*index, value, op.flip())
                    }
                    _ => return true,
                };
                let Some(stats) = columns.get(column_index) else {
                    return true;
                };
                if literal.is_null() {
                    return false;
                }
                let (Some(min), Some(max)) = (&stats.min, &stats.max) else {
                    return false;
                };
                let (Ok(Some(min_order)), Ok(Some(max_order))) = (
                    compare_values(ValueRef::from(min), ValueRef::from(literal)),
                    compare_values(ValueRef::from(max), ValueRef::from(literal)),
                ) else {
                    return true;
                };
                match op {
                    ScanComparison::Eq => {
                        min_order != Ordering::Greater && max_order != Ordering::Less
                    }
                    ScanComparison::NotEq => {
                        min_order != Ordering::Equal || max_order != Ordering::Equal
                    }
                    ScanComparison::Lt => min_order == Ordering::Less,
                    ScanComparison::LtEq => min_order != Ordering::Greater,
                    ScanComparison::Gt => max_order == Ordering::Greater,
                    ScanComparison::GtEq => max_order != Ordering::Less,
                }
            }
            Self::IsNull { operand, negated } => match operand {
                ScanOperand::Literal(value) => value.is_null() != *negated,
                ScanOperand::Column(index) => {
                    let Some(stats) = columns.get(*index) else {
                        return true;
                    };
                    if *negated {
                        stats.null_count < row_count
                    } else {
                        stats.null_count > 0
                    }
                }
            },
            Self::And { left, right } => {
                left.can_match(row_count, columns) && right.can_match(row_count, columns)
            }
            Self::Or { left, right } => {
                left.can_match(row_count, columns) || right.can_match(row_count, columns)
            }
            // Negation needs full three-valued reasoning to prune safely.
            Self::Not { .. } => true,
        }
    }
}

fn operand_ref<'a>(operand: &'a ScanOperand, row: &'a [Value]) -> Result<ValueRef<'a>> {
    match operand {
        ScanOperand::Literal(value) => Ok(ValueRef::from(value)),
        ScanOperand::Column(index) => row.get(*index).map(ValueRef::from).ok_or_else(|| {
            Error::Internal(format!(
                "scan predicate column index {index} is out of bounds for {} projected columns",
                row.len()
            ))
        }),
    }
}

fn validate_operand(operand: &ScanOperand, column_count: usize) -> Result<()> {
    match operand {
        ScanOperand::Column(index) => validate_column(*index, column_count),
        ScanOperand::Literal(_) => Ok(()),
    }
}

fn validate_column(index: usize, column_count: usize) -> Result<()> {
    if index < column_count {
        Ok(())
    } else {
        Err(Error::Internal(format!(
            "scan predicate column index {index} is out of bounds for {column_count} projected columns"
        )))
    }
}

/// Statistics for one table column, in the same order as the table schema.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStatistics {
    /// Number of rows where the column is `NULL`.
    pub null_count: usize,
    /// Smallest non-null value, or `None` when every value is `NULL`.
    pub min: Option<Value>,
    /// Largest non-null value, or `None` when every value is `NULL`.
    pub max: Option<Value>,
}

impl ColumnStatistics {
    /// Creates statistics for an all-null or empty column.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            null_count: 0,
            min: None,
            max: None,
        }
    }
}

/// Table-level statistics exposed as an optional catalog hint.
#[derive(Debug, Clone, PartialEq)]
pub struct TableStatistics {
    /// Number of data rows in the table.
    pub row_count: usize,
    /// Per-column statistics in table schema order.
    pub columns: Vec<ColumnStatistics>,
}

impl TableStatistics {
    /// Statistics for column `index`, when it exists.
    #[must_use]
    pub fn column(&self, index: usize) -> Option<&ColumnStatistics> {
        self.columns.get(index)
    }
}

/// An opaque predicate hint attached to a [`ScanRequest`].
///
/// The executor attaches a [`ScanExpr`] payload for the supported subset of
/// scan filters. Storage implementations can inspect it with
/// [`ScanPredicate::as_expr`] without depending on the planner; catalogs that
/// do not push down predicates can ignore it. The opaque payload remains for
/// backward compatibility with callers that wrap their own predicate types.
#[derive(Clone)]
pub struct ScanPredicate {
    payload: Arc<dyn Any + Send + Sync>,
}

impl ScanPredicate {
    /// Wraps a predicate payload.
    pub fn new<T>(payload: T) -> Self
    where
        T: Any + Send + Sync,
    {
        Self {
            payload: Arc::new(payload),
        }
    }

    /// Wraps a structured pushdown expression.
    #[must_use]
    pub fn from_expr(expr: ScanExpr) -> Self {
        Self::new(expr)
    }

    /// Borrows the payload as `T` when it was created with that type.
    #[must_use]
    pub fn downcast_ref<T: Any>(&self) -> Option<&T> {
        self.payload.as_ref().downcast_ref::<T>()
    }

    /// Borrows the structured pushdown expression when present.
    #[must_use]
    pub fn as_expr(&self) -> Option<&ScanExpr> {
        self.downcast_ref::<ScanExpr>()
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
    ///
    /// A [`ScanExpr`] payload references columns in the projected scan schema,
    /// i.e. positions in `projection`.
    pub predicate: Option<ScanPredicate>,
    /// Optional maximum number of matching rows the scan should produce.
    ///
    /// A catalog that honors `limit` must apply `predicate` first (when
    /// present) and limit the rows that match it. A catalog that ignores
    /// `predicate` must also ignore `limit`, so the executor's limit operator
    /// remains authoritative.
    pub limit: Option<usize>,
    /// Hint that the caller permits using table/column statistics, for example
    /// to prove that a predicate cannot match any row. Statistics are
    /// advisory and must never change query results.
    pub statistics: bool,
}

/// Access to a set of named tables, optionally mutable.
///
/// Storage implements this trait; the planner uses it for name resolution and
/// the executor uses it to scan data. Keeping the trait here lets storage and
/// execution meet without either depending on the other.
///
/// Read methods are required. Write methods have default implementations that
/// return [`Error::Unsupported`], so existing read-only catalogs keep working
/// unchanged while mutable storage can opt in.
pub trait Catalog: Send + Sync {
    /// Schema of `table`, including the table name as each field's relation.
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>>;

    /// Names of all tables, sorted.
    fn table_names(&self) -> Result<Vec<String>>;

    /// Scans `table`, decoding only the columns at `projection` (indices into
    /// the schema returned by [`Catalog::table_schema`]).
    ///
    /// Storage implementations only need to honor the projection here. The
    /// richer [`Catalog::scan_with`] request carries optional predicate, limit
    /// and statistics hints.
    fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>>;

    /// Scans `table` using `request`.
    ///
    /// The default implementation delegates to [`Catalog::scan`] with
    /// `request.projection`, ignoring predicate, limit and statistics hints.
    /// Existing catalogs therefore keep working unchanged, while catalogs that
    /// support pushdown override this method and [`Catalog::supports_scan_pushdown`].
    /// A catalog that applies `request.limit` must apply `request.predicate`
    /// before limiting, and must ignore `limit` if it ignores `predicate`.
    fn scan_with(&self, table: &str, request: &ScanRequest) -> Result<Box<dyn BatchStream>> {
        self.scan(table, &request.projection)
    }

    /// Optionally splits the scan of `table` into independently scannable
    /// slices that the executor may run concurrently.
    ///
    /// The default returns `Ok(None)`, so existing catalogs keep working and
    /// are scanned serially. A catalog that overrides this method guarantees
    /// that concatenating the slices in [`ScanMorsel::ordinal`] order yields
    /// exactly the rows a serial [`Catalog::scan_with`] with the same
    /// `request` yields, with the same projection and predicate semantics and
    /// the same errors at the same logical positions. The `limit` hint is not
    /// meaningful for independent slices: sources must ignore it, and the
    /// executor keeps its own limit operator above a morsel scan.
    fn scan_morsels(
        &self,
        _table: &str,
        _request: &ScanRequest,
    ) -> Result<Option<Box<dyn ScanMorselSource>>> {
        Ok(None)
    }

    /// True when this catalog applies the predicate and limit hints passed to
    /// [`Catalog::scan_with`].
    ///
    /// The default is `false`, so existing catalogs keep working and the
    /// executor retains its own filter and limit operators for correctness.
    fn supports_scan_pushdown(&self) -> bool {
        false
    }

    /// Returns row and column statistics for `table`, when available.
    ///
    /// The default implementation returns `Ok(None)`. Statistics are advisory
    /// and must not change query results; catalogs may use them when a scan
    /// sets [`ScanRequest::statistics`]. The planner also uses row counts to
    /// choose inner-join order and hash build sides, falling back to
    /// deterministic heuristics when statistics are unavailable.
    fn table_statistics(&self, _table: &str) -> Result<Option<TableStatistics>> {
        Ok(None)
    }

    /// Creates a table with `schema` and `rows`, returning the number of rows
    /// stored.
    ///
    /// Rows must be full-width, matching the field order of `schema`. When
    /// `if_not_exists` is true, an existing table with the same name is left
    /// untouched and `Ok(0)` is returned. The write is atomic and durable for
    /// catalogs that support writes.
    fn create_table(
        &self,
        _name: &str,
        _schema: &Schema,
        _rows: Vec<Vec<Value>>,
        _if_not_exists: bool,
    ) -> Result<usize> {
        Err(Error::unsupported(
            "this catalog does not support write statements",
        ))
    }

    /// Appends full-width rows to an existing table, returning how many were
    /// inserted. The write is atomic and durable for catalogs that support
    /// writes.
    fn insert_rows(&self, _table: &str, _rows: Vec<Vec<Value>>) -> Result<usize> {
        Err(Error::unsupported(
            "this catalog does not support write statements",
        ))
    }

    /// Loads rows from a CSV file into `table`.
    ///
    /// When `table` exists, `columns` optionally selects and orders the target
    /// columns by name; otherwise source CSV columns are matched to target
    /// columns by header name (or positionally when `header` is false). When
    /// `table` does not exist, a table is created from the CSV header and
    /// inferred types; `columns` may supply the target column names. Returns
    /// the number of rows loaded.
    fn copy_from_csv(
        &self,
        _table: &str,
        _columns: Option<&[String]>,
        _path: &Path,
        _delimiter: u8,
        _header: bool,
    ) -> Result<usize> {
        Err(Error::unsupported(
            "this catalog does not support write statements",
        ))
    }

    /// Drops `table`.
    ///
    /// When `if_exists` is true a missing table is ignored. The write is
    /// atomic and durable for catalogs that support writes.
    fn drop_table(&self, _table: &str, _if_exists: bool) -> Result<()> {
        Err(Error::unsupported(
            "this catalog does not support write statements",
        ))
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
        assert!(!catalog.supports_scan_pushdown());
        assert!(catalog.table_statistics("t").unwrap().is_none());
        let mut stream = catalog.scan_with("t", &request).unwrap();
        assert!(stream.next().is_none());
        assert_eq!(*catalog.projection.lock().unwrap(), vec![0, 2]);
        assert_eq!(catalog.table_statistics("t").unwrap(), None);
    }

    #[test]
    fn scan_expr_uses_three_valued_logic_and_exact_numeric_comparisons() {
        let row = [
            Value::Int64(9_007_199_254_740_993),
            Value::Float64(2.5),
            Value::Null,
        ];
        let compare = ScanExpr::Compare {
            op: ScanComparison::Gt,
            left: ScanOperand::Column(0),
            right: ScanOperand::Literal(Value::Float64(9_007_199_254_740_992.0)),
        };
        assert_eq!(compare.evaluate(&row).unwrap(), Some(true));
        assert!(compare.matches(&row).unwrap());

        let null_compare = ScanExpr::Compare {
            op: ScanComparison::NotEq,
            left: ScanOperand::Column(2),
            right: ScanOperand::Literal(Value::Int64(1)),
        };
        assert_eq!(null_compare.evaluate(&row).unwrap(), None);
        assert!(!null_compare.matches(&row).unwrap());

        let not_null = ScanExpr::IsNull {
            operand: ScanOperand::Column(2),
            negated: false,
        };
        assert!(not_null.matches(&row).unwrap());

        let conjunction = ScanExpr::And {
            left: Box::new(compare),
            right: Box::new(ScanExpr::Compare {
                op: ScanComparison::Lt,
                left: ScanOperand::Column(1),
                right: ScanOperand::Literal(Value::Float64(3.0)),
            }),
        };
        assert!(conjunction.matches(&row).unwrap());
        let negation = ScanExpr::Not {
            expr: Box::new(ScanExpr::IsNull {
                operand: ScanOperand::Column(0),
                negated: true,
            }),
        };
        assert!(!negation.matches(&row).unwrap());
        assert!(negation.validate_columns(3).is_ok());
        assert!(ScanExpr::Column(2).validate_columns(2).is_err());
    }

    #[test]
    fn scan_expr_prunes_using_statistics_conservatively() {
        let statistics = vec![
            ColumnStatistics {
                null_count: 1,
                min: Some(Value::Int64(10)),
                max: Some(Value::Int64(20)),
            },
            ColumnStatistics {
                null_count: 3,
                min: None,
                max: None,
            },
        ];
        let compare = |op, value| ScanExpr::Compare {
            op,
            left: ScanOperand::Column(0),
            right: ScanOperand::Literal(Value::Int64(value)),
        };
        assert!(compare(ScanComparison::Gt, 15).can_match(3, &statistics));
        assert!(!compare(ScanComparison::Gt, 20).can_match(3, &statistics));
        assert!(compare(ScanComparison::GtEq, 20).can_match(3, &statistics));
        assert!(!compare(ScanComparison::Lt, 10).can_match(3, &statistics));
        assert!(compare(ScanComparison::LtEq, 10).can_match(3, &statistics));
        assert!(!compare(ScanComparison::Eq, 25).can_match(3, &statistics));
        assert!(compare(ScanComparison::Eq, 15).can_match(3, &statistics));
        assert!(!compare(ScanComparison::NotEq, 10).can_match(
            2,
            &[ColumnStatistics {
                null_count: 0,
                min: Some(Value::Int64(10)),
                max: Some(Value::Int64(10)),
            },]
        ));
        assert!(!compare(ScanComparison::Gt, 1).can_match(3, &statistics[1..]));

        let is_null = ScanExpr::IsNull {
            operand: ScanOperand::Column(1),
            negated: false,
        };
        assert!(is_null.can_match(3, &statistics));
        let no_nulls = vec![
            statistics[0].clone(),
            ColumnStatistics {
                null_count: 0,
                min: Some(Value::Int64(1)),
                max: Some(Value::Int64(2)),
            },
        ];
        assert!(!is_null.can_match(3, &no_nulls));
        let is_not_null = ScanExpr::IsNull {
            operand: ScanOperand::Column(1),
            negated: true,
        };
        assert!(!is_not_null.can_match(3, &statistics));
        let non_null_stats = ScanExpr::IsNull {
            operand: ScanOperand::Column(0),
            negated: true,
        };
        assert!(non_null_stats.can_match(3, &statistics));
        assert!(compare(ScanComparison::Eq, 10).can_match(3, &statistics[..1]));
        assert!(!compare(ScanComparison::Eq, 10).can_match(0, &statistics));
    }
}
