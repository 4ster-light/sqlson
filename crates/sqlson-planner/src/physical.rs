//! Physical plans: bound expressions over concrete operator inputs.

use std::fmt;
use std::sync::Arc;

use sqlson_parser::{BinaryOp, CastTarget, JoinType, SortDirection};
use sqlson_types::{Catalog, DataType, Error, Field, Result, Schema};

use crate::expr::{AggregateFunction, ScalarExpr, bind, require_boolean};
use crate::logical::{LogicalPlan, OrderKey, scan_schema};

/// One aggregate computed by a [`PhysicalPlan::HashAggregate`] node.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateSpec {
    /// Aggregate function.
    pub function: AggregateFunction,
    /// Bound argument expression, absent for `count(*)`.
    pub argument: Option<ScalarExpr>,
    /// Type of the produced value.
    pub data_type: DataType,
}

impl AggregateSpec {
    /// Rendered form such as `sum(amount)`.
    #[must_use]
    pub fn label(&self) -> String {
        match &self.argument {
            Some(argument) => format!("{}({argument})", self.function.as_str()),
            None => format!("{}(*)", self.function.as_str()),
        }
    }
}

/// One bound sort key.
#[derive(Debug, Clone, PartialEq)]
pub struct PhysicalSortKey {
    /// Expression producing the key.
    pub expr: ScalarExpr,
    /// Sort direction.
    pub direction: SortDirection,
}

/// A node of the executable plan.
#[derive(Debug, Clone)]
pub enum PhysicalPlan {
    /// Read a table through the catalog, decoding only `projection`.
    Scan {
        /// Table name.
        table: String,
        /// Column indices to decode.
        projection: Vec<usize>,
        /// Filters pushed into this scan. The executor translates the
        /// supported subset into a structured `ScanExpr` hint for storage and
        /// evaluates any residual filters with a filter stream above the scan.
        filters: Vec<ScalarExpr>,
        /// Output schema.
        schema: Arc<Schema>,
    },
    /// Drop rows whose predicate is not true.
    Filter {
        /// Input plan.
        input: Box<PhysicalPlan>,
        /// Boolean predicate.
        predicate: ScalarExpr,
        /// Output schema, identical to the input.
        schema: Arc<Schema>,
    },
    /// Evaluate expressions, one per output column.
    Project {
        /// Input plan.
        input: Box<PhysicalPlan>,
        /// Bound output expressions.
        exprs: Vec<ScalarExpr>,
        /// Output schema.
        schema: Arc<Schema>,
    },
    /// Group rows and compute aggregates.
    HashAggregate {
        /// Input plan.
        input: Box<PhysicalPlan>,
        /// Bound grouping expressions.
        group_exprs: Vec<ScalarExpr>,
        /// Aggregates to compute.
        aggregates: Vec<AggregateSpec>,
        /// Output schema: group keys followed by aggregate values.
        schema: Arc<Schema>,
    },
    /// Hash join on equality keys.
    HashJoin {
        /// Left (probe) input.
        left: Box<PhysicalPlan>,
        /// Right (build) input.
        right: Box<PhysicalPlan>,
        /// Inner or left outer.
        join_type: JoinType,
        /// Keys evaluated against the left input.
        left_keys: Vec<ScalarExpr>,
        /// Keys evaluated against the right input.
        right_keys: Vec<ScalarExpr>,
        /// Residual ON conjuncts, combined with AND.
        filter: Option<ScalarExpr>,
        /// Output schema.
        schema: Arc<Schema>,
    },
    /// Sort all input rows, then drop hidden sort columns.
    Sort {
        /// Input plan.
        input: Box<PhysicalPlan>,
        /// Bound sort keys, evaluated against the input schema.
        keys: Vec<PhysicalSortKey>,
        /// Hidden sort columns appended to the input, dropped from the output.
        dropped: usize,
        /// Output schema, the input schema without the hidden columns.
        schema: Arc<Schema>,
    },
    /// Deduplicate rows over all output columns.
    Distinct {
        /// Input plan.
        input: Box<PhysicalPlan>,
        /// Output schema, identical to the input.
        schema: Arc<Schema>,
    },
    /// Truncate the input after `limit` rows.
    Limit {
        /// Input plan.
        input: Box<PhysicalPlan>,
        /// Maximum row count.
        limit: usize,
        /// Output schema, identical to the input.
        schema: Arc<Schema>,
    },
}

impl PhysicalPlan {
    /// Schema produced by this node.
    #[must_use]
    pub fn schema(&self) -> &Arc<Schema> {
        match self {
            Self::Scan { schema, .. }
            | Self::Filter { schema, .. }
            | Self::Project { schema, .. }
            | Self::HashAggregate { schema, .. }
            | Self::HashJoin { schema, .. }
            | Self::Sort { schema, .. }
            | Self::Distinct { schema, .. }
            | Self::Limit { schema, .. } => schema,
        }
    }

    /// Operator name for plan displays and tests.
    #[must_use]
    pub fn node_name(&self) -> &'static str {
        match self {
            Self::Scan { .. } => "Scan",
            Self::Filter { .. } => "Filter",
            Self::Project { .. } => "Project",
            Self::HashAggregate { .. } => "HashAggregate",
            Self::HashJoin { .. } => "HashJoin",
            Self::Sort { .. } => "Sort",
            Self::Distinct { .. } => "Distinct",
            Self::Limit { .. } => "Limit",
        }
    }

    /// Direct children of this node.
    #[must_use]
    pub fn children(&self) -> Vec<&PhysicalPlan> {
        match self {
            Self::Scan { .. } => Vec::new(),
            Self::Filter { input, .. }
            | Self::Project { input, .. }
            | Self::HashAggregate { input, .. }
            | Self::Sort { input, .. }
            | Self::Distinct { input, .. }
            | Self::Limit { input, .. } => vec![input],
            Self::HashJoin { left, right, .. } => vec![left, right],
        }
    }
}

impl fmt::Display for PhysicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_node(f, 0)
    }
}

impl PhysicalPlan {
    fn fmt_node(&self, f: &mut fmt::Formatter<'_>, depth: usize) -> fmt::Result {
        let indent = "  ".repeat(depth);
        match self {
            Self::Scan {
                table,
                projection,
                filters,
                ..
            } => {
                writeln!(f, "{indent}Scan {table} projection={projection:?}")?;
                for filter in filters {
                    writeln!(f, "{indent}  filter: {filter}")?;
                }
            }
            Self::Filter { predicate, .. } => writeln!(f, "{indent}Filter {predicate}")?,
            Self::Project { exprs, .. } => {
                let exprs = exprs
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(f, "{indent}Project [{exprs}]")?;
            }
            Self::HashAggregate {
                group_exprs,
                aggregates,
                ..
            } => {
                let group_exprs = group_exprs
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                let aggregates = aggregates
                    .iter()
                    .map(AggregateSpec::label)
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(
                    f,
                    "{indent}HashAggregate group_by=[{group_exprs}] aggregates=[{aggregates}]"
                )?;
            }
            Self::HashJoin {
                join_type,
                left_keys,
                right_keys,
                ..
            } => {
                let keys = left_keys
                    .iter()
                    .zip(right_keys)
                    .map(|(left, right)| format!("{left} = {right}"))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                writeln!(f, "{indent}HashJoin ({}) on {keys}", join_type.as_str())?;
            }
            Self::Sort { keys, .. } => {
                let keys = keys
                    .iter()
                    .map(|key| {
                        format!(
                            "{} {}",
                            key.expr,
                            match key.direction {
                                SortDirection::Asc => "ASC",
                                SortDirection::Desc => "DESC",
                            }
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(f, "{indent}Sort [{keys}]")?;
            }
            Self::Distinct { .. } => writeln!(f, "{indent}Distinct")?,
            Self::Limit { limit, .. } => writeln!(f, "{indent}Limit {limit}")?,
        }
        for child in self.children() {
            child.fmt_node(f, depth + 1)?;
        }
        Ok(())
    }
}

/// Converts one logical node into a physical node.
pub(crate) fn plan_node(node: &LogicalPlan, catalog: &dyn Catalog) -> Result<PhysicalPlan> {
    match node {
        LogicalPlan::Scan {
            table,
            alias,
            projection,
            filters,
        } => {
            let schema = scan_schema(catalog, table, alias, projection)?;
            let mut bound_filters = Vec::with_capacity(filters.len());
            for filter in filters {
                let bound = bind(filter, &schema)?;
                require_boolean(&bound, "WHERE")?;
                bound_filters.push(bound);
            }
            Ok(PhysicalPlan::Scan {
                table: table.clone(),
                projection: projection.clone(),
                filters: bound_filters,
                schema,
            })
        }
        LogicalPlan::Filter { input, predicate } => {
            let input = plan_node(input, catalog)?;
            let schema = Arc::clone(input.schema());
            let predicate = bind(predicate, &schema)?;
            require_boolean(&predicate, "WHERE")?;
            Ok(PhysicalPlan::Filter {
                input: Box::new(input),
                predicate,
                schema,
            })
        }
        LogicalPlan::Project { input, items } => {
            let input = plan_node(input, catalog)?;
            let input_schema = Arc::clone(input.schema());
            let mut exprs = Vec::with_capacity(items.len());
            let mut fields = Vec::with_capacity(items.len());
            for item in items {
                let expr = bind(&item.expr, &input_schema)?;
                fields.push(Field::new(item.name.clone(), expr.data_type(), true));
                exprs.push(expr);
            }
            Ok(PhysicalPlan::Project {
                input: Box::new(input),
                exprs,
                schema: Arc::new(Schema::new(fields)),
            })
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => {
            let input = plan_node(input, catalog)?;
            let input_schema = Arc::clone(input.schema());
            let mut group_exprs = Vec::with_capacity(group_by.len());
            let mut fields = Vec::with_capacity(group_by.len() + aggregates.len());
            for (index, key) in group_by.iter().enumerate() {
                let expr = bind(key, &input_schema)?;
                fields.push(Field::new(
                    format!("__group_{index}"),
                    expr.data_type(),
                    true,
                ));
                group_exprs.push(expr);
            }
            let mut specs = Vec::with_capacity(aggregates.len());
            for (index, aggregate) in aggregates.iter().enumerate() {
                let (argument, argument_type) = match &aggregate.argument {
                    Some(argument) => {
                        let bound = bind(argument, &input_schema)?;
                        let data_type = bound.data_type();
                        (Some(bound), data_type)
                    }
                    None => (None, DataType::Null),
                };
                let data_type = aggregate.function.result_type(argument_type)?;
                fields.push(Field::new(format!("__agg_{index}"), data_type, true));
                specs.push(AggregateSpec {
                    function: aggregate.function,
                    argument,
                    data_type,
                });
            }
            Ok(PhysicalPlan::HashAggregate {
                input: Box::new(input),
                group_exprs,
                aggregates: specs,
                schema: Arc::new(Schema::new(fields)),
            })
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            left_keys,
            right_keys,
            filters,
        } => {
            let left = plan_node(left, catalog)?;
            let right = plan_node(right, catalog)?;
            let left_schema = Arc::clone(left.schema());
            let right_schema = Arc::clone(right.schema());
            let mut bound_left = Vec::with_capacity(left_keys.len());
            let mut bound_right = Vec::with_capacity(right_keys.len());
            for (left_key, right_key) in left_keys.iter().zip(right_keys) {
                let left_expr = bind(left_key, &left_schema)?;
                let right_expr = bind(right_key, &right_schema)?;
                let (left_expr, right_expr) = coerce_join_keys(left_expr, right_expr)?;
                bound_left.push(left_expr);
                bound_right.push(right_expr);
            }
            let schema = Arc::new(match join_type {
                JoinType::Inner => left_schema.concat(&right_schema),
                JoinType::Left => left_schema.concat(&right_schema.nullable_all()),
                JoinType::Right => left_schema.nullable_all().concat(&right_schema),
                JoinType::Full => left_schema
                    .nullable_all()
                    .concat(&right_schema.nullable_all()),
            });
            let mut filter = None;
            for residual in filters {
                let bound = bind(residual, &schema)?;
                require_boolean(&bound, "JOIN ON")?;
                filter = Some(match filter {
                    None => bound,
                    Some(existing) => ScalarExpr::Binary {
                        op: BinaryOp::And,
                        left: Box::new(existing),
                        right: Box::new(bound),
                    },
                });
            }
            Ok(PhysicalPlan::HashJoin {
                left: Box::new(left),
                right: Box::new(right),
                join_type: *join_type,
                left_keys: bound_left,
                right_keys: bound_right,
                filter,
                schema,
            })
        }
        LogicalPlan::Sort {
            input,
            keys,
            dropped,
        } => {
            let input = plan_node(input, catalog)?;
            let input_schema = Arc::clone(input.schema());
            let mut bound_keys = Vec::with_capacity(keys.len());
            for key in keys {
                let expr = match &key.key {
                    OrderKey::Ordinal(index) => {
                        let field = input_schema.field(*index).ok_or_else(|| {
                            Error::semantic(format!(
                                "ORDER BY position {} is out of range",
                                index + 1
                            ))
                        })?;
                        ScalarExpr::Column {
                            index: *index,
                            data_type: field.data_type,
                            name: field.name.clone(),
                        }
                    }
                    OrderKey::Expression(expr) => bind(expr, &input_schema)?,
                };
                bound_keys.push(PhysicalSortKey {
                    expr,
                    direction: key.direction,
                });
            }
            let visible = input_schema.len().saturating_sub(*dropped);
            let indices: Vec<usize> = (0..visible).collect();
            let schema = Arc::new(input_schema.project(&indices)?);
            Ok(PhysicalPlan::Sort {
                input: Box::new(input),
                keys: bound_keys,
                dropped: *dropped,
                schema,
            })
        }
        LogicalPlan::Distinct { input } => {
            let input = plan_node(input, catalog)?;
            let schema = Arc::clone(input.schema());
            Ok(PhysicalPlan::Distinct {
                input: Box::new(input),
                schema,
            })
        }
        LogicalPlan::Limit { input, limit } => {
            let input = plan_node(input, catalog)?;
            let schema = Arc::clone(input.schema());
            Ok(PhysicalPlan::Limit {
                input: Box::new(input),
                limit: *limit,
                schema,
            })
        }
    }
}

/// Prepares numeric join keys without lossy widening.
///
/// `int64`/`decimal` pairs coerce to `decimal`, which represents every
/// `int64` exactly. Mixed keys involving `float64` keep their original types:
/// the executor compares and hashes them exactly through
/// [`sqlson_types::Key`], so integers and decimals beyond `2^53` are never
/// rounded to a float key.
fn coerce_join_keys(left: ScalarExpr, right: ScalarExpr) -> Result<(ScalarExpr, ScalarExpr)> {
    let (left_type, right_type) = (left.data_type(), right.data_type());
    if left_type == right_type || left_type == DataType::Null || right_type == DataType::Null {
        return Ok((left, right));
    }
    let cast = |expr: ScalarExpr, target: CastTarget| ScalarExpr::Cast {
        expr: Box::new(expr),
        target,
    };
    match (left_type, right_type) {
        (DataType::Int64, DataType::Decimal) => Ok((cast(left, CastTarget::Decimal), right)),
        (DataType::Decimal, DataType::Int64) => Ok((left, cast(right, CastTarget::Decimal))),
        _ if left_type.is_numeric() && right_type.is_numeric() => Ok((left, right)),
        _ => Err(Error::type_error(format!(
            "join keys have incomparable types {left_type} and {right_type}"
        ))),
    }
}
