//! Physical plans: bound expressions over concrete operator inputs.

use std::fmt;
use std::sync::Arc;

use sqlson_parser::{BinaryOp, CastTarget, ColumnRef, JoinType, SetOperator, SortDirection};
use sqlson_types::{Catalog, DataType, Error, Field, Result, Schema};

use crate::expr::{
    AggregateFunction, ScalarExpr, comparable, literal_to_value, require_boolean_type,
    require_numeric_type, require_text, validate_between_types, validate_binary_types,
    validate_case_types, validate_cast, validate_in_list_types,
};
use crate::logical::{
    LogicalExpr, LogicalPlan, OrderKey, aliased_schema, scan_schema, set_op_schema,
};

/// One aggregate computed by a [`PhysicalPlan::HashAggregate`] node.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateSpec {
    /// Aggregate function.
    pub function: AggregateFunction,
    /// True when `DISTINCT` modifies this aggregate call.
    pub distinct: bool,
    /// Bound argument expression, absent for `count(*)`.
    pub argument: Option<ScalarExpr>,
    /// Optional bound `FILTER (WHERE predicate)` expression.
    pub filter: Option<ScalarExpr>,
    /// Type of the produced value.
    pub data_type: DataType,
}

impl AggregateSpec {
    /// Rendered form such as `sum(amount)`.
    #[must_use]
    pub fn label(&self) -> String {
        let distinct = if self.distinct { "DISTINCT " } else { "" };
        let base = match &self.argument {
            Some(argument) => format!("{}({distinct}{argument})", self.function.as_str()),
            None => format!("{}(*)", self.function.as_str()),
        };
        match &self.filter {
            Some(filter) => format!("{base} FILTER (WHERE {filter})"),
            None => base,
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
#[derive(Debug, Clone, PartialEq)]
pub enum PhysicalPlan {
    /// Single-row, zero-column relation for `FROM`-less queries.
    EmptyRelation {
        /// Always [`Schema::empty`].
        schema: Arc<Schema>,
    },
    /// Set operation (`UNION`, `INTERSECT`, `EXCEPT`).
    SetOp {
        /// Operator kind.
        op: SetOperator,
        /// True when duplicate multiplicity is preserved (`ALL`).
        all: bool,
        /// Left input.
        left: Box<PhysicalPlan>,
        /// Right input.
        right: Box<PhysicalPlan>,
        /// Unified output schema.
        schema: Arc<Schema>,
    },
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
    /// Rename the output of a derived table or CTE reference.
    SubqueryAlias {
        /// Relation alias exposed to enclosing expressions.
        alias: String,
        /// Input plan producing the rows.
        input: Box<PhysicalPlan>,
        /// Output schema with aliased relation and column names.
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
    ///
    /// The right input is always the materialized build side and the left
    /// input is probed; for inner joins the optimizer places the smaller
    /// estimated input on the right.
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
    /// Skip `offset` rows and truncate the input after `limit` rows.
    Limit {
        /// Input plan.
        input: Box<PhysicalPlan>,
        /// Maximum row count, or `None` when only `OFFSET` was specified.
        limit: Option<usize>,
        /// Number of leading rows to skip.
        offset: usize,
        /// Output schema, identical to the input.
        schema: Arc<Schema>,
    },
}

impl PhysicalPlan {
    /// Schema produced by this node.
    #[must_use]
    pub fn schema(&self) -> &Arc<Schema> {
        match self {
            Self::EmptyRelation { schema }
            | Self::SetOp { schema, .. }
            | Self::Scan { schema, .. }
            | Self::SubqueryAlias { schema, .. }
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
            Self::EmptyRelation { .. } => "EmptyRelation",
            Self::SetOp { op, .. } => op.as_str(),
            Self::Scan { .. } => "Scan",
            Self::SubqueryAlias { .. } => "SubqueryAlias",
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
            Self::EmptyRelation { .. } | Self::Scan { .. } => Vec::new(),
            Self::SubqueryAlias { input, .. }
            | Self::Filter { input, .. }
            | Self::Project { input, .. }
            | Self::HashAggregate { input, .. }
            | Self::Sort { input, .. }
            | Self::Distinct { input, .. }
            | Self::Limit { input, .. } => vec![input],
            Self::HashJoin { left, right, .. } | Self::SetOp { left, right, .. } => {
                vec![left, right]
            }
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
            Self::EmptyRelation { .. } => writeln!(f, "{indent}EmptyRelation")?,
            Self::SetOp { op, all, .. } => writeln!(
                f,
                "{indent}{}{}",
                op.as_str(),
                if *all { " ALL" } else { "" }
            )?,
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
            Self::SubqueryAlias { alias, .. } => {
                writeln!(f, "{indent}SubqueryAlias {alias}")?;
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
                writeln!(
                    f,
                    "{indent}HashJoin ({}) build=right on {keys}",
                    join_type.as_str()
                )?;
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
            Self::Limit { limit, offset, .. } => {
                let limit_text = limit.map_or_else(|| "ALL".to_string(), |value| value.to_string());
                if *offset > 0 {
                    writeln!(f, "{indent}Limit {limit_text} OFFSET {offset}")?;
                } else {
                    writeln!(f, "{indent}Limit {limit_text}")?;
                }
            }
        }
        for child in self.children() {
            child.fmt_node(f, depth + 1)?;
        }
        Ok(())
    }
}

/// A correlation parameter exposed by a subquery plan to its parent.
#[derive(Debug, Clone)]
struct FreeRef {
    levels_up: usize,
    column: ColumnRef,
}

/// Per-query binding state, including the outer scopes visible to correlated
/// references and the correlation parameters collected for this query block.
struct QueryBinder<'a> {
    catalog: &'a dyn Catalog,
    outer_schemas: Vec<Arc<Schema>>,
    free_refs: Vec<FreeRef>,
}

impl<'a> QueryBinder<'a> {
    fn new(catalog: &'a dyn Catalog, outer_schemas: Vec<Arc<Schema>>) -> Self {
        Self {
            catalog,
            outer_schemas,
            free_refs: Vec::new(),
        }
    }

    fn bind_outer(&mut self, levels_up: usize, column: &ColumnRef) -> Result<ScalarExpr> {
        if levels_up == 0 {
            return Err(Error::Internal(
                "outer column reference must point at least one level up".to_string(),
            ));
        }
        let schema = self.outer_schemas.get(levels_up - 1).ok_or_else(|| {
            Error::Internal(format!(
                "outer scope depth {levels_up} is not available during binding"
            ))
        })?;
        let index = schema.index_of(column.relation.as_deref(), &column.name)?;
        let field = schema.field(index).ok_or_else(|| {
            Error::Internal(format!("column index {index} is not in the outer scope"))
        })?;
        let canonical = ColumnRef {
            relation: field.relation.clone(),
            name: field.name.clone(),
        };
        let parameter_index = match self
            .free_refs
            .iter()
            .position(|free| free.levels_up == levels_up && free.column == canonical)
        {
            Some(index) => index,
            None => {
                let index = self.free_refs.len();
                self.free_refs.push(FreeRef {
                    levels_up,
                    column: canonical,
                });
                index
            }
        };
        Ok(ScalarExpr::Parameter {
            index: parameter_index,
            data_type: field.data_type,
            name: field.qualified_name(),
        })
    }

    fn bind_subquery(
        &mut self,
        plan: &LogicalPlan,
        schema: &Schema,
    ) -> Result<(Box<PhysicalPlan>, Vec<ScalarExpr>)> {
        let mut outer = Vec::with_capacity(1 + self.outer_schemas.len());
        outer.push(Arc::new(schema.clone()));
        outer.extend(self.outer_schemas.iter().cloned());
        let catalog = self.catalog;
        let (physical, free_refs) = plan_query(plan, catalog, outer)?;
        let mut outer_args = Vec::with_capacity(free_refs.len());
        for free in free_refs {
            if free.levels_up == 1 {
                let index = schema.index_of(free.column.relation.as_deref(), &free.column.name)?;
                let field = schema.field(index).ok_or_else(|| {
                    Error::Internal(format!("column index {index} is not in the input schema"))
                })?;
                outer_args.push(ScalarExpr::Column {
                    index,
                    data_type: field.data_type,
                    name: field.name.clone(),
                });
            } else {
                outer_args.push(self.bind_outer(free.levels_up - 1, &free.column)?);
            }
        }
        Ok((Box::new(physical), outer_args))
    }
}

fn bind_expr(
    expr: &LogicalExpr,
    schema: &Schema,
    binder: &mut QueryBinder<'_>,
) -> Result<ScalarExpr> {
    match expr {
        LogicalExpr::Literal(literal) => Ok(ScalarExpr::Literal(literal_to_value(literal))),
        LogicalExpr::Column(column) => {
            let index = schema.index_of(column.relation.as_deref(), &column.name)?;
            let field = schema.field(index).ok_or_else(|| {
                Error::Internal(format!("column index {index} is not in the schema"))
            })?;
            Ok(ScalarExpr::Column {
                index,
                data_type: field.data_type,
                name: field.name.clone(),
            })
        }
        LogicalExpr::OuterColumn {
            levels_up, column, ..
        } => binder.bind_outer(*levels_up, column),
        LogicalExpr::Wildcard => Err(Error::semantic(
            "'*' is only allowed as a select item or inside count(*)",
        )),
        LogicalExpr::Unary { op, expr } => {
            let inner = bind_expr(expr, schema, binder)?;
            match op {
                sqlson_parser::UnaryOp::Not => require_boolean_type(inner.data_type(), "NOT")?,
                sqlson_parser::UnaryOp::Negate | sqlson_parser::UnaryOp::Plus => {
                    require_numeric_type(inner.data_type(), "a sign")?;
                }
            }
            Ok(ScalarExpr::Unary {
                op: *op,
                expr: Box::new(inner),
            })
        }
        LogicalExpr::Binary { op, left, right } => {
            let left = bind_expr(left, schema, binder)?;
            let right = bind_expr(right, schema, binder)?;
            validate_binary_types(*op, left.data_type(), right.data_type())?;
            Ok(ScalarExpr::Binary {
                op: *op,
                left: Box::new(left),
                right: Box::new(right),
            })
        }
        LogicalExpr::IsNull { expr, negated } => Ok(ScalarExpr::IsNull {
            expr: Box::new(bind_expr(expr, schema, binder)?),
            negated: *negated,
        }),
        LogicalExpr::Cast { expr, target } => {
            let inner = bind_expr(expr, schema, binder)?;
            validate_cast(inner.data_type(), *target)?;
            Ok(ScalarExpr::Cast {
                expr: Box::new(inner),
                target: *target,
            })
        }
        LogicalExpr::Function {
            name,
            distinct,
            args,
            filter,
        } => {
            if crate::expr::is_aggregate_name(name) {
                return Err(Error::semantic(format!(
                    "aggregate function '{}' is not allowed in this position",
                    name.to_ascii_lowercase()
                )));
            }
            if *distinct {
                return Err(Error::semantic(format!(
                    "DISTINCT is only supported for aggregate functions, not '{}'",
                    name.to_ascii_lowercase()
                )));
            }
            if filter.is_some() {
                return Err(Error::semantic(format!(
                    "FILTER is only supported for aggregate functions, not '{}'",
                    name.to_ascii_lowercase()
                )));
            }
            let Some(function) = crate::expr::ScalarFunction::parse(name) else {
                return Err(Error::unsupported(format!(
                    "function '{}' is not implemented; scalar functions: {}; aggregates: count, sum, avg, min, max",
                    name.to_ascii_lowercase(),
                    crate::expr::scalar_function_names()
                )));
            };
            let mut bound = Vec::with_capacity(args.len());
            for arg in args {
                bound.push(bind_expr(arg, schema, binder)?);
            }
            let types: Vec<DataType> = bound.iter().map(ScalarExpr::data_type).collect();
            function.result_type(&types)?;
            Ok(ScalarExpr::Function {
                function,
                args: bound,
            })
        }
        LogicalExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            let bound_operand = match operand {
                Some(operand) => Some(Box::new(bind_expr(operand, schema, binder)?)),
                None => None,
            };
            let operand_type = bound_operand.as_deref().map(ScalarExpr::data_type);
            let mut bound_branches = Vec::with_capacity(when_then.len());
            let mut branch_types = Vec::with_capacity(when_then.len());
            for (when, then) in when_then {
                let bound_when = bind_expr(when, schema, binder)?;
                let bound_then = bind_expr(then, schema, binder)?;
                branch_types.push((bound_when.data_type(), bound_then.data_type()));
                bound_branches.push((bound_when, bound_then));
            }
            let bound_else = match else_expr {
                Some(else_expr) => Some(Box::new(bind_expr(else_expr, schema, binder)?)),
                None => None,
            };
            let else_type = bound_else.as_deref().map(ScalarExpr::data_type);
            let data_type = validate_case_types(operand_type, &branch_types, else_type)?;
            Ok(ScalarExpr::Case {
                operand: bound_operand,
                when_then: bound_branches,
                else_expr: bound_else,
                data_type,
            })
        }
        LogicalExpr::Like {
            expr,
            pattern,
            escape,
            negated,
            case_insensitive,
        } => {
            let expr = bind_expr(expr, schema, binder)?;
            let pattern = bind_expr(pattern, schema, binder)?;
            require_text(expr.data_type(), "LIKE")?;
            require_text(pattern.data_type(), "LIKE pattern")?;
            let escape = match escape {
                Some(escape) => {
                    let bound = bind_expr(escape, schema, binder)?;
                    require_text(bound.data_type(), "LIKE ESCAPE")?;
                    Some(Box::new(bound))
                }
                None => None,
            };
            Ok(ScalarExpr::Like {
                expr: Box::new(expr),
                pattern: Box::new(pattern),
                escape,
                negated: *negated,
                case_insensitive: *case_insensitive,
            })
        }
        LogicalExpr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let expr = bind_expr(expr, schema, binder)?;
            let low = bind_expr(low, schema, binder)?;
            let high = bind_expr(high, schema, binder)?;
            validate_between_types(expr.data_type(), low.data_type(), high.data_type())?;
            Ok(ScalarExpr::Between {
                expr: Box::new(expr),
                low: Box::new(low),
                high: Box::new(high),
                negated: *negated,
            })
        }
        LogicalExpr::InList {
            expr,
            list,
            negated,
        } => {
            let expr = bind_expr(expr, schema, binder)?;
            let mut bound_list = Vec::with_capacity(list.len());
            let mut item_types = Vec::with_capacity(list.len());
            for item in list {
                let bound = bind_expr(item, schema, binder)?;
                item_types.push(bound.data_type());
                bound_list.push(bound);
            }
            validate_in_list_types(expr.data_type(), &item_types)?;
            Ok(ScalarExpr::InList {
                expr: Box::new(expr),
                list: bound_list,
                negated: *negated,
            })
        }
        LogicalExpr::ScalarSubquery { plan, data_type } => {
            let (plan, outer_args) = binder.bind_subquery(plan, schema)?;
            Ok(ScalarExpr::ScalarSubquery {
                plan,
                outer_args,
                data_type: *data_type,
            })
        }
        LogicalExpr::InSubquery {
            expr,
            plan,
            negated,
            value_type,
        } => {
            let left = bind_expr(expr, schema, binder)?;
            if !comparable(left.data_type(), *value_type) {
                return Err(Error::type_error(format!(
                    "cannot compare {} with {value_type} in IN subquery",
                    left.data_type()
                )));
            }
            let (plan, outer_args) = binder.bind_subquery(plan, schema)?;
            Ok(ScalarExpr::InSubquery {
                expr: Box::new(left),
                plan,
                outer_args,
                negated: *negated,
            })
        }
        LogicalExpr::Exists { plan } => {
            let (plan, outer_args) = binder.bind_subquery(plan, schema)?;
            Ok(ScalarExpr::Exists { plan, outer_args })
        }
    }
}

/// Binds a lowered standalone expression against an empty input schema.
pub(crate) fn bind_constant_expr(expr: &LogicalExpr, catalog: &dyn Catalog) -> Result<ScalarExpr> {
    let schema = Schema::empty();
    let mut binder = QueryBinder::new(catalog, Vec::new());
    let bound = bind_expr(expr, &schema, &mut binder)?;
    if !binder.free_refs.is_empty() {
        return Err(Error::semantic(
            "constant expression cannot reference columns of an outer query".to_string(),
        ));
    }
    Ok(bound)
}

/// Plans a query block as a top-level statement.
pub(crate) fn plan_plan(node: &LogicalPlan, catalog: &dyn Catalog) -> Result<PhysicalPlan> {
    let (physical, free_refs) = plan_query(node, catalog, Vec::new())?;
    if !free_refs.is_empty() {
        return Err(Error::Internal(
            "top-level query unexpectedly referenced outer columns".to_string(),
        ));
    }
    Ok(physical)
}

/// Plans one query block, returning the physical plan and the correlation
/// parameters it expects from its parent.
fn plan_query(
    node: &LogicalPlan,
    catalog: &dyn Catalog,
    outer_schemas: Vec<Arc<Schema>>,
) -> Result<(PhysicalPlan, Vec<FreeRef>)> {
    let mut binder = QueryBinder::new(catalog, outer_schemas);
    let physical = plan_node(node, &mut binder)?;
    Ok((physical, binder.free_refs))
}

fn plan_node(node: &LogicalPlan, binder: &mut QueryBinder<'_>) -> Result<PhysicalPlan> {
    let catalog = binder.catalog;
    match node {
        LogicalPlan::EmptyRelation => Ok(PhysicalPlan::EmptyRelation {
            schema: Arc::new(Schema::empty()),
        }),
        LogicalPlan::SetOp {
            op,
            all,
            left,
            right,
        } => {
            let left = plan_node(left, binder)?;
            let right = plan_node(right, binder)?;
            let schema = set_op_schema(*op, left.schema(), right.schema())?;
            Ok(PhysicalPlan::SetOp {
                op: *op,
                all: *all,
                left: Box::new(left),
                right: Box::new(right),
                schema,
            })
        }
        LogicalPlan::Scan {
            table,
            alias,
            projection,
            filters,
        } => {
            let schema = scan_schema(catalog, table, alias, projection)?;
            let mut bound_filters = Vec::with_capacity(filters.len());
            for filter in filters {
                let bound = bind_expr(filter, &schema, binder)?;
                require_boolean_type(bound.data_type(), "WHERE")?;
                bound_filters.push(bound);
            }
            Ok(PhysicalPlan::Scan {
                table: table.clone(),
                projection: projection.clone(),
                filters: bound_filters,
                schema,
            })
        }
        LogicalPlan::SubqueryAlias {
            input,
            alias,
            columns,
        } => {
            let input_schema = input.schema(catalog)?;
            let schema = aliased_schema(&input_schema, alias, columns)?;
            let catalog = binder.catalog;
            let (physical, free_refs) = plan_query(input, catalog, Vec::new())?;
            if !free_refs.is_empty() {
                return Err(Error::unsupported(
                    "correlated derived tables and CTE bodies are not supported".to_string(),
                ));
            }
            Ok(PhysicalPlan::SubqueryAlias {
                alias: alias.clone(),
                input: Box::new(physical),
                schema,
            })
        }
        LogicalPlan::Filter { input, predicate } => {
            let input = plan_node(input, binder)?;
            let schema = Arc::clone(input.schema());
            let predicate = bind_expr(predicate, &schema, binder)?;
            require_boolean_type(predicate.data_type(), "WHERE")?;
            Ok(PhysicalPlan::Filter {
                input: Box::new(input),
                predicate,
                schema,
            })
        }
        LogicalPlan::Project { input, items } => {
            let input = plan_node(input, binder)?;
            let input_schema = Arc::clone(input.schema());
            let mut exprs = Vec::with_capacity(items.len());
            let mut fields = Vec::with_capacity(items.len());
            for item in items {
                let expr = bind_expr(&item.expr, &input_schema, binder)?;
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
            let input = plan_node(input, binder)?;
            let input_schema = Arc::clone(input.schema());
            let mut group_exprs = Vec::with_capacity(group_by.len());
            let mut fields = Vec::with_capacity(group_by.len() + aggregates.len());
            for (index, key) in group_by.iter().enumerate() {
                let expr = bind_expr(key, &input_schema, binder)?;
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
                        let bound = bind_expr(argument, &input_schema, binder)?;
                        let data_type = bound.data_type();
                        (Some(bound), data_type)
                    }
                    None => (None, DataType::Null),
                };
                let filter = match &aggregate.filter {
                    Some(filter) => {
                        let bound = bind_expr(filter, &input_schema, binder)?;
                        require_boolean_type(bound.data_type(), "FILTER")?;
                        Some(bound)
                    }
                    None => None,
                };
                let data_type = aggregate.function.result_type(argument_type)?;
                fields.push(Field::new(format!("__agg_{index}"), data_type, true));
                specs.push(AggregateSpec {
                    function: aggregate.function,
                    distinct: aggregate.distinct,
                    argument,
                    filter,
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
            let left = plan_node(left, binder)?;
            let right = plan_node(right, binder)?;
            let left_schema = Arc::clone(left.schema());
            let right_schema = Arc::clone(right.schema());
            let mut bound_left = Vec::with_capacity(left_keys.len());
            let mut bound_right = Vec::with_capacity(right_keys.len());
            for (left_key, right_key) in left_keys.iter().zip(right_keys) {
                let left_expr = bind_expr(left_key, &left_schema, binder)?;
                let right_expr = bind_expr(right_key, &right_schema, binder)?;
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
                let bound = bind_expr(residual, &schema, binder)?;
                require_boolean_type(bound.data_type(), "JOIN ON")?;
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
            let input = plan_node(input, binder)?;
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
                    OrderKey::Expression(expr) => bind_expr(expr, &input_schema, binder)?,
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
            let input = plan_node(input, binder)?;
            let schema = Arc::clone(input.schema());
            Ok(PhysicalPlan::Distinct {
                input: Box::new(input),
                schema,
            })
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => {
            let input = plan_node(input, binder)?;
            let schema = Arc::clone(input.schema());
            Ok(PhysicalPlan::Limit {
                input: Box::new(input),
                limit: *limit,
                offset: *offset,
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
        (DataType::Date, DataType::Timestamp) => Ok((cast(left, CastTarget::Timestamp), right)),
        (DataType::Timestamp, DataType::Date) => Ok((left, cast(right, CastTarget::Timestamp))),
        _ if left_type.is_numeric() && right_type.is_numeric() => Ok((left, right)),
        _ => Err(Error::type_error(format!(
            "join keys have incomparable types {left_type} and {right_type}"
        ))),
    }
}
