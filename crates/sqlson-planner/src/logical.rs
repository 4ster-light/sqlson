//! Logical plans and the translation from the parsed AST.
//!
//! Logical plans keep expressions symbolic. Column references are resolved and
//! turned into positions only when a physical plan is produced, which lets the
//! optimizer rewrite the tree without rewriting indices.

use std::collections::{BTreeSet, HashSet};
use std::fmt;
use std::sync::Arc;

use sqlson_parser::{
    BinaryOp, ColumnRef, Expr, JoinType, Literal, OrderBy, Select, SelectItem, SortDirection,
    TableRef,
};
use sqlson_types::{Catalog, DataType, Error, Field, Result, Schema};

pub use crate::expr::LogicalExpr;
use crate::expr::{AggregateFunction, is_aggregate_name, logical_type};

/// One item of a logical projection.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionItem {
    /// Expression to evaluate.
    pub expr: LogicalExpr,
    /// Output column name.
    pub name: String,
}

/// One aggregate call used by an aggregate node.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateCall {
    /// Aggregate function.
    pub function: AggregateFunction,
    /// Argument expression, or `None` for `count(*)`.
    pub argument: Option<LogicalExpr>,
}

impl AggregateCall {
    /// Builds a call from an aggregate function expression.
    fn from_expr(expr: &LogicalExpr) -> Result<Self> {
        let LogicalExpr::Function { name, args } = expr else {
            return Err(Error::Internal(
                "aggregate call must be a function expression".to_string(),
            ));
        };
        let function = AggregateFunction::parse(name)
            .ok_or_else(|| Error::Internal(format!("'{name}' is not an aggregate function")))?;
        let argument = match (function, args.as_slice()) {
            (AggregateFunction::Count, []) => None,
            (AggregateFunction::Count, [LogicalExpr::Wildcard]) => None,
            (_, [LogicalExpr::Wildcard]) => {
                return Err(Error::semantic(format!(
                    "'*' is only allowed as count(*), not {}",
                    function.as_str()
                )));
            }
            (_, [argument]) => Some(argument.clone()),
            _ => {
                return Err(Error::semantic(format!(
                    "{} expects exactly one argument",
                    function.as_str()
                )));
            }
        };
        if let Some(argument) = &argument {
            if contains_aggregate(argument) {
                return Err(Error::semantic(
                    "aggregate functions cannot be nested".to_string(),
                ));
            }
        }
        Ok(Self { function, argument })
    }

    /// Rendered form such as `sum(amount)` or `count(*)`.
    #[must_use]
    pub fn label(&self) -> String {
        match &self.argument {
            Some(argument) => format!("{}({argument})", self.function.as_str()),
            None => format!("{}(*)", self.function.as_str()),
        }
    }
}

/// How an `ORDER BY` key addresses its input.
#[derive(Debug, Clone, PartialEq)]
pub enum OrderKey {
    /// One-based position in the select list, stored zero-based.
    Ordinal(usize),
    /// Expression over output columns.
    Expression(LogicalExpr),
}

/// One logical sort key.
#[derive(Debug, Clone, PartialEq)]
pub struct SortKey {
    /// What to sort by.
    pub key: OrderKey,
    /// Direction.
    pub direction: SortDirection,
}

/// A node of the logical plan.
#[derive(Debug, Clone, PartialEq)]
pub enum LogicalPlan {
    /// Read a table, optionally decoding only some columns and carrying
    /// logically pushed-down filters.
    Scan {
        /// Table name.
        table: String,
        /// Relation name used in expressions.
        alias: String,
        /// Indices into the table schema that the scan must produce.
        projection: Vec<usize>,
        /// Filters attached by logical predicate pushdown. The executor
        /// Filters attached by logical predicate pushdown. The executor
        /// forwards supported conjuncts to storage through `ScanRequest` and
        /// keeps residual predicates in a filter stream above the scan.
        filters: Vec<LogicalExpr>,
    },
    /// Rename the output columns of a derived table or CTE reference.
    SubqueryAlias {
        /// Input plan producing the relation rows.
        input: Box<LogicalPlan>,
        /// Relation alias exposed to enclosing expressions.
        alias: String,
        /// Optional explicit output column names, empty when omitted.
        columns: Vec<String>,
    },
    /// Filter rows by a predicate.
    Filter {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Predicate, which must be boolean.
        predicate: LogicalExpr,
    },
    /// Evaluate a list of expressions, one output column each.
    Project {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Output expressions and names.
        items: Vec<ProjectionItem>,
    },
    /// Group rows and compute aggregates.
    Aggregate {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Grouping expressions.
        group_by: Vec<LogicalExpr>,
        /// Aggregate calls, deduplicated.
        aggregates: Vec<AggregateCall>,
    },
    /// Hash join on equality keys.
    Join {
        /// Left input.
        left: Box<LogicalPlan>,
        /// Right input.
        right: Box<LogicalPlan>,
        /// Inner or left outer.
        join_type: JoinType,
        /// Keys evaluated against the left input.
        left_keys: Vec<LogicalExpr>,
        /// Keys evaluated against the right input.
        right_keys: Vec<LogicalExpr>,
        /// Residual `ON` conjuncts evaluated over each joined pair.
        filters: Vec<LogicalExpr>,
    },
    /// Sort all rows, then drop trailing hidden sort columns.
    Sort {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Sort keys.
        keys: Vec<SortKey>,
        /// Hidden sort columns appended to the input, dropped from the output.
        dropped: usize,
    },
    /// Deduplicate rows over all output columns.
    Distinct {
        /// Input plan.
        input: Box<LogicalPlan>,
    },
    /// Keep at most `limit` rows.
    Limit {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Maximum number of rows.
        limit: usize,
    },
}

/// Schema of a scan with the given projection, with fields renamed to the
/// scan alias.
pub(crate) fn scan_schema(
    catalog: &dyn Catalog,
    table: &str,
    alias: &str,
    projection: &[usize],
) -> Result<Arc<Schema>> {
    let full = catalog.table_schema(table)?;
    let mut fields = Vec::with_capacity(projection.len());
    for index in projection {
        let field = full.field(*index).ok_or_else(|| {
            Error::Internal(format!(
                "projection index {index} is out of bounds for table '{table}'"
            ))
        })?;
        fields.push(field.clone().with_relation(alias));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// Applies an alias relation and optional explicit column names to a schema.
pub(crate) fn aliased_schema(
    input: &Schema,
    alias: &str,
    columns: &[String],
) -> Result<Arc<Schema>> {
    if !columns.is_empty() && columns.len() != input.len() {
        return Err(Error::semantic(format!(
            "subquery alias '{alias}' has {} column names but the subquery returns {} columns",
            columns.len(),
            input.len()
        )));
    }
    let mut seen = HashSet::new();
    let mut fields = Vec::with_capacity(input.len());
    for (index, field) in input.fields().iter().enumerate() {
        let mut renamed = field.clone();
        renamed.relation = Some(alias.to_string());
        if let Some(name) = columns.get(index) {
            if !seen.insert(name.clone()) {
                return Err(Error::semantic(format!(
                    "duplicate column name '{name}' in alias list for '{alias}'"
                )));
            }
            renamed.name = name.clone();
        }
        fields.push(renamed);
    }
    Ok(Arc::new(Schema::new(fields)))
}

impl LogicalPlan {
    /// Schema produced by this node.
    pub fn schema(&self, catalog: &dyn Catalog) -> Result<Arc<Schema>> {
        match self {
            Self::Scan {
                table,
                alias,
                projection,
                ..
            } => scan_schema(catalog, table, alias, projection),
            Self::SubqueryAlias {
                input,
                alias,
                columns,
            } => {
                let input = input.schema(catalog)?;
                aliased_schema(&input, alias, columns)
            }
            Self::Filter { input, .. } => input.schema(catalog),
            Self::Project { input, items } => {
                let input_schema = input.schema(catalog)?;
                project_schema(&input_schema, items)
            }
            Self::Aggregate {
                input,
                group_by,
                aggregates,
            } => {
                let input_schema = input.schema(catalog)?;
                aggregate_schema(&input_schema, group_by, aggregates)
            }
            Self::Join {
                left,
                right,
                join_type,
                ..
            } => {
                let left = left.schema(catalog)?;
                let right = right.schema(catalog)?;
                Ok(Arc::new(match join_type {
                    JoinType::Inner => left.concat(&right),
                    JoinType::Left => left.concat(&right.nullable_all()),
                    JoinType::Right => left.nullable_all().concat(&right),
                    JoinType::Full => left.nullable_all().concat(&right.nullable_all()),
                }))
            }
            Self::Sort { input, dropped, .. } => {
                let input = input.schema(catalog)?;
                if *dropped == 0 {
                    return Ok(input);
                }
                let visible = input.len().saturating_sub(*dropped);
                let indices: Vec<usize> = (0..visible).collect();
                Ok(Arc::new(input.project(&indices)?))
            }
            Self::Limit { input, .. } | Self::Distinct { input } => input.schema(catalog),
        }
    }

    /// Child plans, used by rules and plan displays.
    #[must_use]
    pub fn children(&self) -> Vec<&LogicalPlan> {
        match self {
            Self::Scan { .. } => Vec::new(),
            Self::SubqueryAlias { input, .. }
            | Self::Filter { input, .. }
            | Self::Project { input, .. }
            | Self::Aggregate { input, .. }
            | Self::Distinct { input }
            | Self::Sort { input, .. }
            | Self::Limit { input, .. } => vec![input],
            Self::Join { left, right, .. } => vec![left, right],
        }
    }
}

impl fmt::Display for LogicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_node(f, 0)
    }
}

impl LogicalPlan {
    fn fmt_node(&self, f: &mut fmt::Formatter<'_>, depth: usize) -> fmt::Result {
        let indent = "  ".repeat(depth);
        match self {
            Self::Scan {
                table,
                alias,
                projection,
                filters,
            } => {
                let filters = filters
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(" AND ");
                writeln!(
                    f,
                    "{indent}Scan table={table} alias={alias} projection={projection:?} filters=[{filters}]"
                )?;
            }
            Self::SubqueryAlias { alias, columns, .. } => {
                if columns.is_empty() {
                    writeln!(f, "{indent}SubqueryAlias {alias}")?;
                } else {
                    writeln!(
                        f,
                        "{indent}SubqueryAlias {alias} columns={}",
                        columns.join(",")
                    )?;
                }
            }
            Self::Filter { predicate, .. } => writeln!(f, "{indent}Filter {predicate}")?,
            Self::Project { items, .. } => {
                let items = items
                    .iter()
                    .map(|item| format!("{} AS {}", item.expr, item.name))
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(f, "{indent}Project [{items}]")?;
            }
            Self::Aggregate {
                group_by,
                aggregates,
                ..
            } => {
                let group_by = group_by
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                let aggregates = aggregates
                    .iter()
                    .map(AggregateCall::label)
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(
                    f,
                    "{indent}Aggregate group_by=[{group_by}] aggregates=[{aggregates}]"
                )?;
            }
            Self::Join {
                join_type,
                left_keys,
                right_keys,
                filters,
                ..
            } => {
                let keys = left_keys
                    .iter()
                    .zip(right_keys)
                    .map(|(left, right)| format!("{left} = {right}"))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                writeln!(f, "{indent}Join ({}) on {keys}", join_type.as_str())?;
                for filter in filters {
                    writeln!(f, "{indent}  filter: {filter}")?;
                }
            }
            Self::Sort { keys, dropped, .. } => {
                let keys = keys
                    .iter()
                    .map(|key| {
                        let target = match &key.key {
                            OrderKey::Ordinal(index) => format!("#{}", index + 1),
                            OrderKey::Expression(expr) => expr.to_string(),
                        };
                        format!(
                            "{target} {}",
                            match key.direction {
                                SortDirection::Asc => "ASC",
                                SortDirection::Desc => "DESC",
                            }
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let dropped = if *dropped > 0 {
                    format!(" drop {dropped}")
                } else {
                    String::new()
                };
                writeln!(f, "{indent}Sort [{keys}]{dropped}")?;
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

/// Schema of an aggregate node over `input_schema`.
fn aggregate_schema(
    input_schema: &Schema,
    group_by: &[LogicalExpr],
    aggregates: &[AggregateCall],
) -> Result<Arc<Schema>> {
    let mut fields = Vec::with_capacity(group_by.len() + aggregates.len());
    for (index, key) in group_by.iter().enumerate() {
        fields.push(Field::new(
            format!("__group_{index}"),
            logical_type(key, input_schema)?,
            true,
        ));
    }
    for (index, aggregate) in aggregates.iter().enumerate() {
        let argument_type = match &aggregate.argument {
            Some(argument) => logical_type(argument, input_schema)?,
            None => DataType::Null,
        };
        fields.push(Field::new(
            format!("__agg_{index}"),
            aggregate.function.result_type(argument_type)?,
            true,
        ));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// Schema produced by projecting `items` over `input_schema`.
fn project_schema(input_schema: &Schema, items: &[ProjectionItem]) -> Result<Arc<Schema>> {
    let mut fields = Vec::with_capacity(items.len());
    for item in items {
        fields.push(Field::new(
            item.name.clone(),
            logical_type(&item.expr, input_schema)?,
            true,
        ));
    }
    Ok(Arc::new(Schema::new(fields)))
}

#[derive(Debug, Clone)]
struct CteDef {
    name: String,
    plan: Arc<LogicalPlan>,
}

/// Planning context for one query block.
struct BuildContext<'a> {
    catalog: &'a dyn Catalog,
    ctes: Vec<CteDef>,
    /// Outer query scopes visible to correlated subqueries, nearest first.
    outer: Vec<Arc<Schema>>,
}

impl<'a> BuildContext<'a> {
    fn lookup_cte(&self, name: &str) -> Option<&CteDef> {
        self.ctes.iter().rev().find(|cte| cte.name == name)
    }

    fn lower_expr(&self, expr: &Expr, scope: &Schema) -> Result<LogicalExpr> {
        match expr {
            Expr::Literal(literal) => Ok(LogicalExpr::Literal(literal.clone())),
            Expr::Column(column) => {
                if let Some(relation) = column.relation.as_deref() {
                    // A range-table alias in an inner scope hides an outer
                    // alias with the same name, even if the column is missing.
                    if has_relation(scope, relation) {
                        let _ = scope.index_of(Some(relation), &column.name)?;
                        return Ok(LogicalExpr::Column(column.clone()));
                    }
                } else if try_resolve(scope, column)?.is_some() {
                    return Ok(LogicalExpr::Column(column.clone()));
                }
                for (index, outer_schema) in self.outer.iter().enumerate() {
                    let field_index = if let Some(relation) = column.relation.as_deref() {
                        if has_relation(outer_schema, relation) {
                            Some(outer_schema.index_of(Some(relation), &column.name)?)
                        } else {
                            None
                        }
                    } else {
                        try_resolve(outer_schema, column)?
                    };
                    if let Some(field_index) = field_index {
                        let field = outer_schema.field(field_index).ok_or_else(|| {
                            Error::Internal(format!(
                                "column index {field_index} is not in the outer scope"
                            ))
                        })?;
                        return Ok(LogicalExpr::OuterColumn {
                            levels_up: index + 1,
                            column: column.clone(),
                            data_type: field.data_type,
                        });
                    }
                }
                match scope.index_of(column.relation.as_deref(), &column.name) {
                    Err(error) => Err(error),
                    Ok(_) => Err(Error::Internal(
                        "column resolution lost its target".to_string(),
                    )),
                }
            }
            Expr::Wildcard => Ok(LogicalExpr::Wildcard),
            Expr::Unary { op, expr } => Ok(LogicalExpr::Unary {
                op: *op,
                expr: Box::new(self.lower_expr(expr, scope)?),
            }),
            Expr::Binary { op, left, right } => Ok(LogicalExpr::Binary {
                op: *op,
                left: Box::new(self.lower_expr(left, scope)?),
                right: Box::new(self.lower_expr(right, scope)?),
            }),
            Expr::IsNull { expr, negated } => Ok(LogicalExpr::IsNull {
                expr: Box::new(self.lower_expr(expr, scope)?),
                negated: *negated,
            }),
            Expr::Cast { expr, target } => Ok(LogicalExpr::Cast {
                expr: Box::new(self.lower_expr(expr, scope)?),
                target: *target,
            }),
            Expr::Function { name, args } => {
                let mut lowered = Vec::with_capacity(args.len());
                for arg in args {
                    lowered.push(self.lower_expr(arg, scope)?);
                }
                Ok(LogicalExpr::Function {
                    name: name.clone(),
                    args: lowered,
                })
            }
            Expr::ScalarSubquery { query } => {
                let plan = self.lower_subquery(query, scope)?;
                let schema = plan.schema(self.catalog)?;
                if schema.len() != 1 {
                    return Err(Error::semantic(format!(
                        "scalar subquery must return exactly one column, found {}",
                        schema.len()
                    )));
                }
                let data_type = schema
                    .field(0)
                    .map(|field| field.data_type)
                    .ok_or_else(|| Error::Internal("subquery column is missing".to_string()))?;
                Ok(LogicalExpr::ScalarSubquery {
                    plan: Box::new(plan),
                    data_type,
                })
            }
            Expr::InSubquery {
                expr,
                query,
                negated,
            } => {
                let left = self.lower_expr(expr, scope)?;
                let plan = self.lower_subquery(query, scope)?;
                let schema = plan.schema(self.catalog)?;
                if schema.len() != 1 {
                    return Err(Error::semantic(format!(
                        "IN subquery must return exactly one column, found {}",
                        schema.len()
                    )));
                }
                let value_type = schema
                    .field(0)
                    .map(|field| field.data_type)
                    .ok_or_else(|| Error::Internal("subquery column is missing".to_string()))?;
                Ok(LogicalExpr::InSubquery {
                    expr: Box::new(left),
                    plan: Box::new(plan),
                    negated: *negated,
                    value_type,
                })
            }
            Expr::Exists { query } => {
                let plan = self.lower_subquery(query, scope)?;
                Ok(LogicalExpr::Exists {
                    plan: Box::new(plan),
                })
            }
        }
    }

    fn lower_subquery(&self, query: &Select, scope: &Schema) -> Result<LogicalPlan> {
        let mut outer = Vec::with_capacity(1 + self.outer.len());
        outer.push(Arc::new(scope.clone()));
        outer.extend(self.outer.iter().cloned());
        build_select_internal(query, self.catalog, &self.ctes, &outer)
    }

    fn build_table_ref(&self, table: &TableRef) -> Result<(LogicalPlan, Arc<Schema>)> {
        match table {
            TableRef::Table { name, alias } => {
                if let Some(cte) = self.lookup_cte(name) {
                    let alias = alias.clone().unwrap_or_else(|| name.clone());
                    let plan = LogicalPlan::SubqueryAlias {
                        input: Box::new((*cte.plan).clone()),
                        alias,
                        columns: Vec::new(),
                    };
                    let schema = plan.schema(self.catalog)?;
                    return Ok((plan, schema));
                }
                let alias = alias.clone().unwrap_or_else(|| name.clone());
                let full = self.catalog.table_schema(name)?;
                let plan = LogicalPlan::Scan {
                    table: name.clone(),
                    alias: alias.clone(),
                    projection: (0..full.len()).collect(),
                    filters: Vec::new(),
                };
                let schema = plan.schema(self.catalog)?;
                Ok((plan, schema))
            }
            TableRef::Subquery {
                query,
                alias,
                columns,
            } => {
                // Derived tables are not lateral, so they do not see outer
                // query scopes. They do see the CTE scope in effect.
                let body = build_select_internal(query, self.catalog, &self.ctes, &[])?;
                let plan = LogicalPlan::SubqueryAlias {
                    input: Box::new(body),
                    alias: alias.clone(),
                    columns: columns.clone(),
                };
                let schema = plan.schema(self.catalog)?;
                Ok((plan, schema))
            }
        }
    }
}

fn has_relation(schema: &Schema, relation: &str) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| field.relation.as_deref() == Some(relation))
}

fn try_resolve(schema: &Schema, column: &ColumnRef) -> Result<Option<usize>> {
    let matches = schema
        .fields()
        .iter()
        .filter(|field| {
            field.name == column.name
                && column
                    .relation
                    .as_deref()
                    .is_none_or(|relation| field.relation.as_deref() == Some(relation))
        })
        .count();
    if matches == 0 {
        Ok(None)
    } else {
        schema
            .index_of(column.relation.as_deref(), &column.name)
            .map(Some)
    }
}

/// Lowers a standalone expression that cannot reference table columns.
///
/// Used by write statements such as `INSERT ... VALUES` whose expressions are
/// evaluated as constants but still support the full scalar expression,
/// function, cast and subquery grammar.
pub(crate) fn lower_constant_expr(expr: &Expr, catalog: &dyn Catalog) -> Result<LogicalExpr> {
    let ctx = BuildContext {
        catalog,
        ctes: Vec::new(),
        outer: Vec::new(),
    };
    let scope = Schema::empty();
    let lowered = ctx.lower_expr(expr, &scope)?;
    let _ = logical_type(&lowered, &scope)?;
    Ok(lowered)
}

/// Builds the logical plan for a parsed statement.
pub fn build(select: &Select, catalog: &dyn Catalog) -> Result<LogicalPlan> {
    build_select_internal(select, catalog, &[], &[])
}

fn build_select_internal(
    select: &Select,
    catalog: &dyn Catalog,
    parent_ctes: &[CteDef],
    outer_scopes: &[Arc<Schema>],
) -> Result<LogicalPlan> {
    let mut ctes = parent_ctes.to_vec();
    let mut local_names = HashSet::new();
    for cte in &select.ctes {
        if !local_names.insert(cte.name.clone()) {
            return Err(Error::semantic(format!(
                "duplicate CTE name '{}'",
                cte.name
            )));
        }
        let body = build_select_internal(&cte.query, catalog, &ctes, &[])?;
        let wrapped = LogicalPlan::SubqueryAlias {
            input: Box::new(body),
            alias: cte.name.clone(),
            columns: cte.columns.clone(),
        };
        // Validate the definition even when the CTE is never referenced.
        let _ = wrapped.schema(catalog)?;
        ctes.push(CteDef {
            name: cte.name.clone(),
            plan: Arc::new(wrapped),
        });
    }
    let ctx = BuildContext {
        catalog,
        ctes,
        outer: outer_scopes.to_vec(),
    };

    let (mut plan, scope) = build_from(select, &ctx)?;

    if let Some(selection) = &select.selection {
        let predicate = ctx.lower_expr(selection, &scope)?;
        let data_type = logical_type(&predicate, &scope)?;
        if data_type != DataType::Boolean {
            return Err(Error::type_error(format!(
                "WHERE expects a boolean predicate, found {data_type}"
            )));
        }
        plan = LogicalPlan::Filter {
            input: Box::new(plan),
            predicate,
        };
    }

    let items = lower_projection(&select.projection, &scope, &ctx)?;
    let ordinal_items = items.clone();

    let mut group_by = Vec::with_capacity(select.group_by.len());
    for key in &select.group_by {
        let lowered = ctx.lower_expr(key, &scope)?;
        if contains_aggregate(&lowered) {
            return Err(Error::semantic(
                "aggregate functions are not allowed in GROUP BY".to_string(),
            ));
        }
        let _ = logical_type(&lowered, &scope)?;
        group_by.push(lowered);
    }

    let having = match &select.having {
        Some(having) => Some(ctx.lower_expr(having, &scope)?),
        None => None,
    };

    let items_have_aggregate = items.iter().any(|item| contains_aggregate(&item.expr));
    let having_has_aggregate = having.as_ref().is_some_and(contains_aggregate);
    let order_has_aggregate = select
        .order_by
        .iter()
        .any(|order_by| parser_contains_aggregate(&order_by.expr));
    let has_aggregates =
        !group_by.is_empty() || having.is_some() || items_have_aggregate || order_has_aggregate;

    if select.having.is_some()
        && group_by.is_empty()
        && !having_has_aggregate
        && !items_have_aggregate
        && !order_has_aggregate
    {
        return Err(Error::semantic(
            "HAVING requires GROUP BY or an aggregate function".to_string(),
        ));
    }

    let (input_plan, hidden_context, visible_items) = if has_aggregates {
        let mut aggregates = Vec::new();
        for item in &items {
            collect_aggregates(&item.expr, &mut aggregates)?;
        }
        if let Some(having) = &having {
            collect_aggregates(having, &mut aggregates)?;
        }
        for order_by in &select.order_by {
            collect_parser_aggregates(&order_by.expr, &ctx, &scope, &mut aggregates)?;
        }
        let aggregate_schema = aggregate_schema(&scope, &group_by, &aggregates)?;

        let mut rewritten = Vec::with_capacity(items.len());
        for item in items {
            let expr = rewrite_aggregate_expr(&item.expr, &group_by, &aggregates, &scope)?;
            let _ = logical_type(&expr, &aggregate_schema)?;
            rewritten.push(ProjectionItem {
                expr,
                name: item.name,
            });
        }

        let aggregate = LogicalPlan::Aggregate {
            input: Box::new(plan),
            group_by: group_by.clone(),
            aggregates: aggregates.clone(),
        };
        let aggregate_plan = match &having {
            Some(having) => {
                let predicate = rewrite_aggregate_expr(having, &group_by, &aggregates, &scope)?;
                let data_type = logical_type(&predicate, &aggregate_schema)?;
                if data_type != DataType::Boolean {
                    return Err(Error::type_error(format!(
                        "HAVING expects a boolean predicate, found {data_type}"
                    )));
                }
                LogicalPlan::Filter {
                    input: Box::new(aggregate),
                    predicate,
                }
            }
            None => aggregate,
        };

        (
            aggregate_plan,
            HiddenContext::Aggregate {
                group_by: group_by.clone(),
                aggregates,
                schema: aggregate_schema,
                scope: Arc::clone(&scope),
            },
            rewritten,
        )
    } else {
        for item in &items {
            let _ = logical_type(&item.expr, &scope)?;
        }
        (plan, HiddenContext::Scope(Arc::clone(&scope)), items)
    };

    let visible_schema = project_schema(hidden_context.input_schema(), &visible_items)?;
    let mut all_items = visible_items;
    let mut keys = Vec::with_capacity(select.order_by.len());
    let mut hidden_count = 0usize;
    for order_by in &select.order_by {
        let resolved = resolve_order_key(
            order_by,
            &ordinal_items,
            &visible_schema,
            &hidden_context,
            select.distinct,
            &ctx,
            &scope,
        )?;
        let key = match resolved {
            ResolvedKey::Ordinal(index) => OrderKey::Ordinal(index),
            ResolvedKey::Expression(expr) => OrderKey::Expression(expr),
            ResolvedKey::Hidden(expr) => {
                let index = all_items.len();
                all_items.push(ProjectionItem {
                    expr,
                    name: format!("__sort_{hidden_count}"),
                });
                hidden_count += 1;
                OrderKey::Ordinal(index)
            }
        };
        keys.push(SortKey {
            key,
            direction: order_by.direction,
        });
    }

    let mut plan = LogicalPlan::Project {
        input: Box::new(input_plan),
        items: all_items,
    };

    if select.distinct {
        plan = LogicalPlan::Distinct {
            input: Box::new(plan),
        };
    }

    if !keys.is_empty() {
        plan = LogicalPlan::Sort {
            input: Box::new(plan),
            keys,
            dropped: hidden_count,
        };
    }

    if let Some(limit) = select.limit {
        plan = LogicalPlan::Limit {
            input: Box::new(plan),
            limit: usize::try_from(limit).unwrap_or(usize::MAX),
        };
    }

    Ok(plan)
}

fn lower_projection(
    projection: &[SelectItem],
    scope: &Schema,
    ctx: &BuildContext<'_>,
) -> Result<Vec<ProjectionItem>> {
    let mut expanded = Vec::new();
    for item in projection {
        if item.expr == Expr::Wildcard {
            if item.alias.is_some() {
                return Err(Error::semantic("'*' cannot have an alias".to_string()));
            }
            for field in scope.fields() {
                expanded.push(ProjectionItem {
                    expr: LogicalExpr::Column(ColumnRef {
                        relation: field.relation.clone(),
                        name: field.name.clone(),
                    }),
                    name: field.name.clone(),
                });
            }
        } else {
            let expr = ctx.lower_expr(&item.expr, scope)?;
            let name = item.alias.clone().unwrap_or_else(|| item.expr.label());
            expanded.push(ProjectionItem { expr, name });
        }
    }
    if expanded.is_empty() {
        return Err(Error::semantic("the select list is empty".to_string()));
    }
    Ok(expanded)
}

fn build_from(select: &Select, ctx: &BuildContext<'_>) -> Result<(LogicalPlan, Arc<Schema>)> {
    let (mut plan, mut schema) = ctx.build_table_ref(&select.from)?;

    for join in &select.joins {
        let (right, right_schema) = ctx.build_table_ref(&join.table)?;
        let combined_scope = schema.concat(&right_schema);
        let on = ctx.lower_expr(&join.on, &combined_scope)?;
        let (left_keys, right_keys, filters) = extract_join_keys(&on, &schema, &right_schema)?;
        let combined = match join.join_type {
            JoinType::Inner => schema.concat(&right_schema),
            JoinType::Left => schema.concat(&right_schema.nullable_all()),
            JoinType::Right => schema.nullable_all().concat(&right_schema),
            JoinType::Full => schema.nullable_all().concat(&right_schema.nullable_all()),
        };
        plan = LogicalPlan::Join {
            left: Box::new(plan),
            right: Box::new(right),
            join_type: join.join_type,
            left_keys,
            right_keys,
            filters,
        };
        schema = Arc::new(combined);
    }

    Ok((plan, schema))
}

/// How a resolved `ORDER BY` key addresses the rows being sorted.
enum ResolvedKey {
    /// Position in the select list, zero based.
    Ordinal(usize),
    /// Expression over output columns.
    Expression(LogicalExpr),
    /// Expression over input columns, materialized as a hidden sort column.
    Hidden(LogicalExpr),
}

/// The schema hidden `ORDER BY` keys resolve against.
enum HiddenContext {
    /// Plain query: keys bind against the FROM scope.
    Scope(Arc<Schema>),
    /// Grouped query: keys are rewritten against the aggregate schema first.
    Aggregate {
        /// Grouping expressions.
        group_by: Vec<LogicalExpr>,
        /// Aggregate calls collected from the whole query.
        aggregates: Vec<AggregateCall>,
        /// Output schema of the aggregate node.
        schema: Arc<Schema>,
        /// FROM scope used for aggregate rewriting.
        scope: Arc<Schema>,
    },
}

impl HiddenContext {
    fn input_schema(&self) -> &Schema {
        match self {
            Self::Scope(schema) => schema,
            Self::Aggregate { schema, .. } => schema,
        }
    }
}

fn resolve_order_key(
    order_by: &OrderBy,
    items: &[ProjectionItem],
    visible_schema: &Schema,
    hidden: &HiddenContext,
    distinct: bool,
    ctx: &BuildContext<'_>,
    scope: &Schema,
) -> Result<ResolvedKey> {
    if let Expr::Literal(Literal::Int64(ordinal)) = &order_by.expr {
        let index = usize::try_from(*ordinal)
            .ok()
            .and_then(|value| value.checked_sub(1))
            .filter(|index| *index < visible_schema.len())
            .ok_or_else(|| {
                Error::semantic(format!(
                    "ORDER BY position {ordinal} is out of range; the result has {} columns",
                    visible_schema.len()
                ))
            })?;
        return Ok(ResolvedKey::Ordinal(index));
    }

    let lowered_input = match ctx.lower_expr(&order_by.expr, scope) {
        Ok(expr) => {
            if let Some(index) = items.iter().position(|item| item.expr == expr) {
                return Ok(ResolvedKey::Ordinal(index));
            }
            Some(expr)
        }
        Err(_) => None,
    };

    if let Ok(lowered_visible) = ctx.lower_expr(&order_by.expr, visible_schema) {
        if logical_type(&lowered_visible, visible_schema).is_ok() {
            return Ok(ResolvedKey::Expression(lowered_visible));
        }
    }

    if distinct {
        return Err(Error::semantic(
            "ORDER BY expressions must appear in the select list when using SELECT DISTINCT"
                .to_string(),
        ));
    }

    let expr = match hidden {
        HiddenContext::Scope(_) => lowered_input.ok_or_else(|| {
            Error::unsupported(
                "ORDER BY must reference an output column, an output alias, an ordinal, \
                 or an expression over the query inputs"
                    .to_string(),
            )
        })?,
        HiddenContext::Aggregate {
            group_by,
            aggregates,
            scope: aggregate_scope,
            ..
        } => {
            let base = lowered_input.ok_or_else(|| {
                Error::unsupported(
                    "ORDER BY must reference an output column, an output alias, an ordinal, \
                     or an expression over the query inputs"
                        .to_string(),
                )
            })?;
            rewrite_aggregate_expr(&base, group_by, aggregates, aggregate_scope)?
        }
    };
    logical_type(&expr, hidden.input_schema()).map_err(|error| {
        Error::unsupported(format!(
            "ORDER BY must reference an output column, an output alias, an ordinal, \
             or an expression over the query inputs: {error}"
        ))
    })?;
    Ok(ResolvedKey::Hidden(expr))
}

fn extract_join_keys(
    on: &LogicalExpr,
    left: &Schema,
    right: &Schema,
) -> Result<(Vec<LogicalExpr>, Vec<LogicalExpr>, Vec<LogicalExpr>)> {
    let combined = left.concat(&right.nullable_all());
    let mut left_keys = Vec::new();
    let mut right_keys = Vec::new();
    let mut filters = Vec::new();

    for conjunct in split_conjuncts(on) {
        if let LogicalExpr::Binary {
            op: BinaryOp::Eq,
            left: left_expr,
            right: right_expr,
        } = &conjunct
        {
            match (
                side_use(left_expr, left, right, &combined)?,
                side_use(right_expr, left, right, &combined)?,
            ) {
                (Side::Left, Side::Right) => {
                    left_keys.push((**left_expr).clone());
                    right_keys.push((**right_expr).clone());
                    continue;
                }
                (Side::Right, Side::Left) => {
                    left_keys.push((**right_expr).clone());
                    right_keys.push((**left_expr).clone());
                    continue;
                }
                _ => {}
            }
        }
        // Anything that is not a cross-side equality, including equalities
        // that stay within one side, filters each joined pair instead.
        filters.push(conjunct);
    }

    for (left_key, right_key) in left_keys.iter().zip(&right_keys) {
        let left_type = logical_type(left_key, left)?;
        let right_type = logical_type(right_key, right)?;
        if !crate::expr::comparable(left_type, right_type) {
            return Err(Error::type_error(format!(
                "join keys have incomparable types {left_type} and {right_type}"
            )));
        }
    }

    Ok((left_keys, right_keys, filters))
}

/// Which input of a join an expression refers to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    Left,
    Right,
    Both,
}

/// Classifies an expression by the join input it reads from.
pub(crate) fn side_use(
    expr: &LogicalExpr,
    left: &Schema,
    right: &Schema,
    combined: &Schema,
) -> Result<Side> {
    let mut used_left = false;
    let mut used_right = false;
    for column in collect_columns(expr) {
        let in_left = left
            .index_of(column.relation.as_deref(), &column.name)
            .is_ok();
        let in_right = right
            .index_of(column.relation.as_deref(), &column.name)
            .is_ok();
        match (in_left, in_right) {
            (true, false) => used_left = true,
            (false, true) => used_right = true,
            (true, true) => {
                return Err(Error::semantic(format!(
                    "ambiguous column '{column}'; qualify it with a table name"
                )));
            }
            (false, false) => match combined.index_of(column.relation.as_deref(), &column.name) {
                Ok(_) => {
                    return Err(Error::Internal(format!(
                        "column '{column}' resolved against the combined schema but not its inputs"
                    )));
                }
                Err(error) => return Err(error),
            },
        }
    }
    Ok(match (used_left, used_right) {
        (true, true) => Side::Both,
        (true, false) => Side::Left,
        (false, true) => Side::Right,
        (false, false) => Side::Both,
    })
}

/// Collects columns of the current query scope referenced by `expr`,
/// including columns referenced from inside nested subqueries.
pub(crate) fn collect_columns(expr: &LogicalExpr) -> Vec<ColumnRef> {
    let mut columns = Vec::new();
    collect_current_expr_columns(expr, &mut columns);
    columns
}

fn collect_current_expr_columns(expr: &LogicalExpr, columns: &mut Vec<ColumnRef>) {
    match expr {
        LogicalExpr::Column(column) => columns.push(column.clone()),
        LogicalExpr::OuterColumn { .. } => {}
        LogicalExpr::Literal(_) | LogicalExpr::Wildcard => {}
        LogicalExpr::Unary { expr, .. }
        | LogicalExpr::IsNull { expr, .. }
        | LogicalExpr::Cast { expr, .. } => collect_current_expr_columns(expr, columns),
        LogicalExpr::Binary { left, right, .. } => {
            collect_current_expr_columns(left, columns);
            collect_current_expr_columns(right, columns);
        }
        LogicalExpr::Function { args, .. } => {
            for arg in args {
                collect_current_expr_columns(arg, columns);
            }
        }
        LogicalExpr::ScalarSubquery { plan, .. } | LogicalExpr::Exists { plan } => {
            collect_plan_parent_columns(plan, 0, columns);
        }
        LogicalExpr::InSubquery { expr, plan, .. } => {
            collect_current_expr_columns(expr, columns);
            collect_plan_parent_columns(plan, 0, columns);
        }
    }
}

fn collect_plan_parent_columns(
    plan: &LogicalPlan,
    block_depth: usize,
    columns: &mut Vec<ColumnRef>,
) {
    match plan {
        LogicalPlan::Scan { filters, .. } => {
            for filter in filters {
                collect_subquery_expr_columns(filter, block_depth, columns);
            }
        }
        LogicalPlan::SubqueryAlias { .. } => {
            // Derived tables and CTE bodies cannot correlate with this scope.
        }
        LogicalPlan::Filter { input, predicate } => {
            collect_subquery_expr_columns(predicate, block_depth, columns);
            collect_plan_parent_columns(input, block_depth, columns);
        }
        LogicalPlan::Project { input, items } => {
            for item in items {
                collect_subquery_expr_columns(&item.expr, block_depth, columns);
            }
            collect_plan_parent_columns(input, block_depth, columns);
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => {
            for key in group_by {
                collect_subquery_expr_columns(key, block_depth, columns);
            }
            for aggregate in aggregates {
                if let Some(argument) = &aggregate.argument {
                    collect_subquery_expr_columns(argument, block_depth, columns);
                }
            }
            collect_plan_parent_columns(input, block_depth, columns);
        }
        LogicalPlan::Join {
            left,
            right,
            left_keys,
            right_keys,
            filters,
            ..
        } => {
            for key in left_keys.iter().chain(right_keys) {
                collect_subquery_expr_columns(key, block_depth, columns);
            }
            for filter in filters {
                collect_subquery_expr_columns(filter, block_depth, columns);
            }
            collect_plan_parent_columns(left, block_depth, columns);
            collect_plan_parent_columns(right, block_depth, columns);
        }
        LogicalPlan::Sort { input, keys, .. } => {
            for key in keys {
                if let OrderKey::Expression(expr) = &key.key {
                    collect_subquery_expr_columns(expr, block_depth, columns);
                }
            }
            collect_plan_parent_columns(input, block_depth, columns);
        }
        LogicalPlan::Distinct { input } | LogicalPlan::Limit { input, .. } => {
            collect_plan_parent_columns(input, block_depth, columns);
        }
    }
}

fn collect_subquery_expr_columns(
    expr: &LogicalExpr,
    block_depth: usize,
    columns: &mut Vec<ColumnRef>,
) {
    match expr {
        LogicalExpr::OuterColumn {
            levels_up, column, ..
        } => {
            if *levels_up == block_depth + 1 {
                columns.push(column.clone());
            }
        }
        LogicalExpr::Column(_) => {}
        LogicalExpr::Literal(_) | LogicalExpr::Wildcard => {}
        LogicalExpr::Unary { expr, .. }
        | LogicalExpr::IsNull { expr, .. }
        | LogicalExpr::Cast { expr, .. } => {
            collect_subquery_expr_columns(expr, block_depth, columns);
        }
        LogicalExpr::Binary { left, right, .. } => {
            collect_subquery_expr_columns(left, block_depth, columns);
            collect_subquery_expr_columns(right, block_depth, columns);
        }
        LogicalExpr::Function { args, .. } => {
            for arg in args {
                collect_subquery_expr_columns(arg, block_depth, columns);
            }
        }
        LogicalExpr::ScalarSubquery { plan, .. } | LogicalExpr::Exists { plan } => {
            collect_plan_parent_columns(plan, block_depth + 1, columns);
        }
        LogicalExpr::InSubquery { expr, plan, .. } => {
            collect_subquery_expr_columns(expr, block_depth, columns);
            collect_plan_parent_columns(plan, block_depth + 1, columns);
        }
    }
}

fn contains_aggregate(expr: &LogicalExpr) -> bool {
    match expr {
        LogicalExpr::Function { name, args } => {
            is_aggregate_name(name) || args.iter().any(contains_aggregate)
        }
        LogicalExpr::Unary { expr, .. }
        | LogicalExpr::IsNull { expr, .. }
        | LogicalExpr::Cast { expr, .. } => contains_aggregate(expr),
        LogicalExpr::Binary { left, right, .. } => {
            contains_aggregate(left) || contains_aggregate(right)
        }
        LogicalExpr::InSubquery { expr, .. } => contains_aggregate(expr),
        LogicalExpr::Literal(_)
        | LogicalExpr::Column(_)
        | LogicalExpr::OuterColumn { .. }
        | LogicalExpr::Wildcard
        | LogicalExpr::ScalarSubquery { .. }
        | LogicalExpr::Exists { .. } => false,
    }
}

fn parser_contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Function { name, args } => {
            is_aggregate_name(name) || args.iter().any(parser_contains_aggregate)
        }
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } | Expr::Cast { expr, .. } => {
            parser_contains_aggregate(expr)
        }
        Expr::Binary { left, right, .. } => {
            parser_contains_aggregate(left) || parser_contains_aggregate(right)
        }
        Expr::InSubquery { expr, .. } => parser_contains_aggregate(expr),
        Expr::Literal(_)
        | Expr::Column(_)
        | Expr::Wildcard
        | Expr::ScalarSubquery { .. }
        | Expr::Exists { .. } => false,
    }
}

fn collect_aggregates(expr: &LogicalExpr, aggregates: &mut Vec<AggregateCall>) -> Result<()> {
    match expr {
        LogicalExpr::Function { name, args } if is_aggregate_name(name) => {
            let call = AggregateCall::from_expr(expr)?;
            if !aggregates.contains(&call) {
                aggregates.push(call);
            }
            Ok(())
        }
        LogicalExpr::Function { args, .. } => {
            for arg in args {
                collect_aggregates(arg, aggregates)?;
            }
            Ok(())
        }
        LogicalExpr::Unary { expr, .. }
        | LogicalExpr::IsNull { expr, .. }
        | LogicalExpr::Cast { expr, .. } => collect_aggregates(expr, aggregates),
        LogicalExpr::Binary { left, right, .. } => {
            collect_aggregates(left, aggregates)?;
            collect_aggregates(right, aggregates)
        }
        LogicalExpr::InSubquery { expr, .. } => collect_aggregates(expr, aggregates),
        LogicalExpr::Literal(_)
        | LogicalExpr::Column(_)
        | LogicalExpr::OuterColumn { .. }
        | LogicalExpr::Wildcard
        | LogicalExpr::ScalarSubquery { .. }
        | LogicalExpr::Exists { .. } => Ok(()),
    }
}

fn collect_parser_aggregates(
    expr: &Expr,
    ctx: &BuildContext<'_>,
    scope: &Schema,
    aggregates: &mut Vec<AggregateCall>,
) -> Result<()> {
    match expr {
        Expr::Function { name, args } if is_aggregate_name(name) => {
            let lowered = ctx.lower_expr(expr, scope)?;
            collect_aggregates(&lowered, aggregates)
        }
        Expr::Function { args, .. } => {
            for arg in args {
                collect_parser_aggregates(arg, ctx, scope, aggregates)?;
            }
            Ok(())
        }
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } | Expr::Cast { expr, .. } => {
            collect_parser_aggregates(expr, ctx, scope, aggregates)
        }
        Expr::Binary { left, right, .. } => {
            collect_parser_aggregates(left, ctx, scope, aggregates)?;
            collect_parser_aggregates(right, ctx, scope, aggregates)
        }
        Expr::InSubquery { expr, .. } => collect_parser_aggregates(expr, ctx, scope, aggregates),
        Expr::Literal(_)
        | Expr::Column(_)
        | Expr::Wildcard
        | Expr::ScalarSubquery { .. }
        | Expr::Exists { .. } => Ok(()),
    }
}

fn find_group_index(expr: &LogicalExpr, group_by: &[LogicalExpr], scope: &Schema) -> Option<usize> {
    if let Some(index) = group_by.iter().position(|key| key == expr) {
        return Some(index);
    }
    if let LogicalExpr::Column(column) = expr {
        let target = scope
            .index_of(column.relation.as_deref(), &column.name)
            .ok()?;
        group_by.iter().position(|key| match key {
            LogicalExpr::Column(candidate) => {
                scope
                    .index_of(candidate.relation.as_deref(), &candidate.name)
                    .ok()
                    == Some(target)
            }
            _ => false,
        })
    } else {
        None
    }
}

fn rewrite_aggregate_expr(
    expr: &LogicalExpr,
    group_by: &[LogicalExpr],
    aggregates: &[AggregateCall],
    scope: &Schema,
) -> Result<LogicalExpr> {
    if let Some(index) = find_group_index(expr, group_by, scope) {
        return Ok(LogicalExpr::Column(ColumnRef {
            relation: None,
            name: format!("__group_{index}"),
        }));
    }
    match expr {
        LogicalExpr::Function { name, .. } if is_aggregate_name(name) => {
            let call = AggregateCall::from_expr(expr)?;
            let index = aggregates
                .iter()
                .position(|candidate| *candidate == call)
                .ok_or_else(|| Error::Internal("aggregate call was not collected".to_string()))?;
            Ok(LogicalExpr::Column(ColumnRef {
                relation: None,
                name: format!("__agg_{index}"),
            }))
        }
        LogicalExpr::Column(column) => Err(Error::semantic(format!(
            "column '{column}' must appear in GROUP BY or be used in an aggregate function"
        ))),
        LogicalExpr::Wildcard => Err(Error::semantic(
            "'*' is not allowed in a grouped select list".to_string(),
        )),
        LogicalExpr::Literal(_) | LogicalExpr::OuterColumn { .. } => Ok(expr.clone()),
        LogicalExpr::Cast { expr, target } => Ok(LogicalExpr::Cast {
            expr: Box::new(rewrite_aggregate_expr(expr, group_by, aggregates, scope)?),
            target: *target,
        }),
        LogicalExpr::Unary { op, expr } => Ok(LogicalExpr::Unary {
            op: *op,
            expr: Box::new(rewrite_aggregate_expr(expr, group_by, aggregates, scope)?),
        }),
        LogicalExpr::Binary { op, left, right } => Ok(LogicalExpr::Binary {
            op: *op,
            left: Box::new(rewrite_aggregate_expr(left, group_by, aggregates, scope)?),
            right: Box::new(rewrite_aggregate_expr(right, group_by, aggregates, scope)?),
        }),
        LogicalExpr::IsNull { expr, negated } => Ok(LogicalExpr::IsNull {
            expr: Box::new(rewrite_aggregate_expr(expr, group_by, aggregates, scope)?),
            negated: *negated,
        }),
        LogicalExpr::Function { name, args } => Ok(LogicalExpr::Function {
            name: name.clone(),
            args: args
                .iter()
                .map(|arg| rewrite_aggregate_expr(arg, group_by, aggregates, scope))
                .collect::<Result<Vec<_>>>()?,
        }),
        LogicalExpr::ScalarSubquery { plan, data_type } => {
            let plan = rewrite_outer_plan((**plan).clone(), group_by, aggregates, scope, 0)?;
            Ok(LogicalExpr::ScalarSubquery {
                plan: Box::new(plan),
                data_type: *data_type,
            })
        }
        LogicalExpr::Exists { plan } => {
            let plan = rewrite_outer_plan((**plan).clone(), group_by, aggregates, scope, 0)?;
            Ok(LogicalExpr::Exists {
                plan: Box::new(plan),
            })
        }
        LogicalExpr::InSubquery {
            expr,
            plan,
            negated,
            value_type,
        } => {
            let expr = rewrite_aggregate_expr(expr, group_by, aggregates, scope)?;
            let plan = rewrite_outer_plan((**plan).clone(), group_by, aggregates, scope, 0)?;
            Ok(LogicalExpr::InSubquery {
                expr: Box::new(expr),
                plan: Box::new(plan),
                negated: *negated,
                value_type: *value_type,
            })
        }
    }
}

fn rewrite_outer_plan(
    plan: LogicalPlan,
    group_by: &[LogicalExpr],
    aggregates: &[AggregateCall],
    scope: &Schema,
    depth: usize,
) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::Scan {
            table,
            alias,
            projection,
            filters,
        } => {
            let mut rewritten = Vec::with_capacity(filters.len());
            for filter in filters {
                rewritten.push(rewrite_outer_expr(
                    filter, group_by, aggregates, scope, depth,
                )?);
            }
            Ok(LogicalPlan::Scan {
                table,
                alias,
                projection,
                filters: rewritten,
            })
        }
        LogicalPlan::SubqueryAlias {
            input,
            alias,
            columns,
        } => Ok(LogicalPlan::SubqueryAlias {
            input,
            alias,
            columns,
        }),
        LogicalPlan::Filter { input, predicate } => Ok(LogicalPlan::Filter {
            input: Box::new(rewrite_outer_plan(
                *input, group_by, aggregates, scope, depth,
            )?),
            predicate: rewrite_outer_expr(predicate, group_by, aggregates, scope, depth)?,
        }),
        LogicalPlan::Project { input, items } => {
            let mut rewritten = Vec::with_capacity(items.len());
            for item in items {
                rewritten.push(ProjectionItem {
                    expr: rewrite_outer_expr(item.expr, group_by, aggregates, scope, depth)?,
                    name: item.name,
                });
            }
            Ok(LogicalPlan::Project {
                input: Box::new(rewrite_outer_plan(
                    *input, group_by, aggregates, scope, depth,
                )?),
                items: rewritten,
            })
        }
        LogicalPlan::Aggregate {
            input,
            group_by: inner_group_by,
            aggregates: inner_aggregates,
        } => {
            let mut rewritten_group = Vec::with_capacity(inner_group_by.len());
            for key in inner_group_by {
                rewritten_group.push(rewrite_outer_expr(key, group_by, aggregates, scope, depth)?);
            }
            let mut rewritten_aggregates = Vec::with_capacity(inner_aggregates.len());
            for call in inner_aggregates {
                rewritten_aggregates.push(AggregateCall {
                    function: call.function,
                    argument: match call.argument {
                        Some(argument) => Some(rewrite_outer_expr(
                            argument, group_by, aggregates, scope, depth,
                        )?),
                        None => None,
                    },
                });
            }
            Ok(LogicalPlan::Aggregate {
                input: Box::new(rewrite_outer_plan(
                    *input, group_by, aggregates, scope, depth,
                )?),
                group_by: rewritten_group,
                aggregates: rewritten_aggregates,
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
            let mut rewritten_left = Vec::with_capacity(left_keys.len());
            let mut rewritten_right = Vec::with_capacity(right_keys.len());
            for (left_key, right_key) in left_keys.into_iter().zip(right_keys) {
                rewritten_left.push(rewrite_outer_expr(
                    left_key, group_by, aggregates, scope, depth,
                )?);
                rewritten_right.push(rewrite_outer_expr(
                    right_key, group_by, aggregates, scope, depth,
                )?);
            }
            let mut rewritten_filters = Vec::with_capacity(filters.len());
            for filter in filters {
                rewritten_filters.push(rewrite_outer_expr(
                    filter, group_by, aggregates, scope, depth,
                )?);
            }
            Ok(LogicalPlan::Join {
                left: Box::new(rewrite_outer_plan(
                    *left, group_by, aggregates, scope, depth,
                )?),
                right: Box::new(rewrite_outer_plan(
                    *right, group_by, aggregates, scope, depth,
                )?),
                join_type,
                left_keys: rewritten_left,
                right_keys: rewritten_right,
                filters: rewritten_filters,
            })
        }
        LogicalPlan::Sort {
            input,
            keys,
            dropped,
        } => {
            let mut rewritten = Vec::with_capacity(keys.len());
            for key in keys {
                let key_expr = match key.key {
                    OrderKey::Ordinal(index) => OrderKey::Ordinal(index),
                    OrderKey::Expression(expr) => OrderKey::Expression(rewrite_outer_expr(
                        expr, group_by, aggregates, scope, depth,
                    )?),
                };
                rewritten.push(SortKey {
                    key: key_expr,
                    direction: key.direction,
                });
            }
            Ok(LogicalPlan::Sort {
                input: Box::new(rewrite_outer_plan(
                    *input, group_by, aggregates, scope, depth,
                )?),
                keys: rewritten,
                dropped,
            })
        }
        LogicalPlan::Distinct { input } => Ok(LogicalPlan::Distinct {
            input: Box::new(rewrite_outer_plan(
                *input, group_by, aggregates, scope, depth,
            )?),
        }),
        LogicalPlan::Limit { input, limit } => Ok(LogicalPlan::Limit {
            input: Box::new(rewrite_outer_plan(
                *input, group_by, aggregates, scope, depth,
            )?),
            limit,
        }),
    }
}

fn rewrite_outer_expr(
    expr: LogicalExpr,
    group_by: &[LogicalExpr],
    aggregates: &[AggregateCall],
    scope: &Schema,
    depth: usize,
) -> Result<LogicalExpr> {
    match expr {
        LogicalExpr::OuterColumn {
            levels_up,
            column,
            data_type,
        } => {
            if levels_up == depth + 1 {
                let target = LogicalExpr::Column(column.clone());
                let index = find_group_index(&target, group_by, scope).ok_or_else(|| {
                    Error::semantic(format!(
                        "column '{column}' must appear in GROUP BY or be used in an aggregate function"
                    ))
                })?;
                Ok(LogicalExpr::OuterColumn {
                    levels_up,
                    column: ColumnRef {
                        relation: None,
                        name: format!("__group_{index}"),
                    },
                    data_type,
                })
            } else {
                Ok(LogicalExpr::OuterColumn {
                    levels_up,
                    column,
                    data_type,
                })
            }
        }
        LogicalExpr::ScalarSubquery { plan, data_type } => Ok(LogicalExpr::ScalarSubquery {
            plan: Box::new(rewrite_outer_plan(
                *plan,
                group_by,
                aggregates,
                scope,
                depth + 1,
            )?),
            data_type,
        }),
        LogicalExpr::Exists { plan } => Ok(LogicalExpr::Exists {
            plan: Box::new(rewrite_outer_plan(
                *plan,
                group_by,
                aggregates,
                scope,
                depth + 1,
            )?),
        }),
        LogicalExpr::InSubquery {
            expr,
            plan,
            negated,
            value_type,
        } => Ok(LogicalExpr::InSubquery {
            expr: Box::new(rewrite_outer_expr(
                *expr, group_by, aggregates, scope, depth,
            )?),
            plan: Box::new(rewrite_outer_plan(
                *plan,
                group_by,
                aggregates,
                scope,
                depth + 1,
            )?),
            negated,
            value_type,
        }),
        LogicalExpr::Unary { op, expr } => Ok(LogicalExpr::Unary {
            op,
            expr: Box::new(rewrite_outer_expr(
                *expr, group_by, aggregates, scope, depth,
            )?),
        }),
        LogicalExpr::Binary { op, left, right } => Ok(LogicalExpr::Binary {
            op,
            left: Box::new(rewrite_outer_expr(
                *left, group_by, aggregates, scope, depth,
            )?),
            right: Box::new(rewrite_outer_expr(
                *right, group_by, aggregates, scope, depth,
            )?),
        }),
        LogicalExpr::IsNull { expr, negated } => Ok(LogicalExpr::IsNull {
            expr: Box::new(rewrite_outer_expr(
                *expr, group_by, aggregates, scope, depth,
            )?),
            negated,
        }),
        LogicalExpr::Cast { expr, target } => Ok(LogicalExpr::Cast {
            expr: Box::new(rewrite_outer_expr(
                *expr, group_by, aggregates, scope, depth,
            )?),
            target,
        }),
        LogicalExpr::Function { name, args } => {
            let mut rewritten = Vec::with_capacity(args.len());
            for arg in args {
                rewritten.push(rewrite_outer_expr(arg, group_by, aggregates, scope, depth)?);
            }
            Ok(LogicalExpr::Function {
                name,
                args: rewritten,
            })
        }
        other => Ok(other),
    }
}

/// Splits a predicate into its `AND` conjuncts.
pub(crate) fn split_conjuncts(expr: &LogicalExpr) -> Vec<LogicalExpr> {
    match expr {
        LogicalExpr::Binary {
            op: BinaryOp::And,
            left,
            right,
        } => {
            let mut conjuncts = split_conjuncts(left);
            conjuncts.extend(split_conjuncts(right));
            conjuncts
        }
        other => vec![other.clone()],
    }
}

/// Joins conjuncts back together with `AND`.
pub(crate) fn and_all(conjuncts: Vec<LogicalExpr>) -> Option<LogicalExpr> {
    conjuncts
        .into_iter()
        .reduce(|left, right| LogicalExpr::Binary {
            op: BinaryOp::And,
            left: Box::new(left),
            right: Box::new(right),
        })
}

/// A column identity used by projection pruning.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ColumnId {
    pub(crate) relation: Option<String>,
    pub(crate) name: String,
}

/// Collects the columns referenced by `expr`, resolved against `schema`.
pub(crate) fn collect_column_ids(
    expr: &LogicalExpr,
    schema: &Schema,
) -> Result<BTreeSet<ColumnId>> {
    let mut ids = BTreeSet::new();
    for column in collect_columns(expr) {
        let index = schema.index_of(column.relation.as_deref(), &column.name)?;
        let field = schema
            .field(index)
            .ok_or_else(|| Error::Internal(format!("column index {index} is not in the schema")))?;
        ids.insert(ColumnId {
            relation: field.relation.clone(),
            name: field.name.clone(),
        });
    }
    Ok(ids)
}

/// True when `schema` contains the field identified by `id`.
pub(crate) fn schema_has(schema: &Schema, id: &ColumnId) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| field.relation == id.relation && field.name == id.name)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::test_catalog::TestCatalog;
    use sqlson_parser::parse_sql;

    #[test]
    fn builds_scan_filter_project() {
        let catalog = TestCatalog::sales();
        let select = parse_sql("SELECT region FROM sales WHERE amount > 10").unwrap();
        let plan = build(&select, &catalog).unwrap();
        let schema = plan.schema(&catalog).unwrap();
        assert_eq!(schema.headers(), vec!["region"]);
        assert!(matches!(plan, LogicalPlan::Project { .. }));
    }

    #[test]
    fn rewrites_aggregates_to_internal_columns() {
        let catalog = TestCatalog::sales();
        let select = parse_sql("SELECT region, sum(amount) FROM sales GROUP BY region").unwrap();
        let plan = build(&select, &catalog).unwrap();
        let schema = plan.schema(&catalog).unwrap();
        assert_eq!(schema.headers(), vec!["region", "sum(amount)"]);
        let LogicalPlan::Project { items, .. } = &plan else {
            panic!("expected project");
        };
        assert_eq!(
            items[1].expr,
            LogicalExpr::Column(ColumnRef {
                relation: None,
                name: "__agg_0".to_string()
            })
        );
    }

    #[test]
    fn rejects_ungrouped_columns() {
        let catalog = TestCatalog::sales();
        let select = parse_sql("SELECT region, sum(amount) FROM sales").unwrap();
        let error = build(&select, &catalog).unwrap_err();
        assert!(error.to_string().contains("GROUP BY"), "{error}");
    }

    #[test]
    fn resolves_order_by_ordinals_and_aliases() {
        let catalog = TestCatalog::sales();
        let select = parse_sql(
            "SELECT region, sum(amount) AS total FROM sales GROUP BY region ORDER BY 2 DESC",
        )
        .unwrap();
        let plan = build(&select, &catalog).unwrap();
        let LogicalPlan::Sort { keys, .. } = &plan else {
            panic!("expected sort");
        };
        assert_eq!(keys[0].key, OrderKey::Ordinal(1));

        let select = parse_sql(
            "SELECT region, sum(amount) AS total FROM sales GROUP BY region ORDER BY total",
        )
        .unwrap();
        let plan = build(&select, &catalog).unwrap();
        assert!(matches!(plan, LogicalPlan::Sort { .. }));
    }

    #[test]
    fn order_by_inputs_become_hidden_sort_columns() {
        let catalog = TestCatalog::sales();
        let select = parse_sql("SELECT region FROM sales ORDER BY amount DESC").unwrap();
        let plan = build(&select, &catalog).unwrap();
        let LogicalPlan::Sort { dropped, .. } = &plan else {
            panic!("expected sort");
        };
        assert_eq!(*dropped, 1);
    }

    #[test]
    fn distinct_deduplicates_the_projection() {
        let catalog = TestCatalog::sales();
        let select = parse_sql("SELECT DISTINCT region FROM sales").unwrap();
        let plan = build(&select, &catalog).unwrap();
        let rendered = format!("{plan}");
        assert!(rendered.contains("Distinct"), "{rendered}");
    }

    #[test]
    fn distinct_rejects_order_by_over_hidden_columns() {
        let catalog = TestCatalog::sales();
        let select = parse_sql("SELECT DISTINCT region FROM sales ORDER BY amount").unwrap();
        let error = build(&select, &catalog).unwrap_err();
        assert!(error.to_string().contains("SELECT DISTINCT"), "{error}");
    }

    #[test]
    fn having_filters_groups() {
        let catalog = TestCatalog::sales();
        let select = parse_sql(
            "SELECT region, count(*) AS n FROM sales GROUP BY region HAVING count(*) > 2",
        )
        .unwrap();
        let plan = build(&select, &catalog).unwrap();
        let rendered = format!("{plan}");
        assert!(rendered.contains("Filter"), "{rendered}");
    }

    #[test]
    fn rejects_having_without_grouping_or_aggregates() {
        let catalog = TestCatalog::sales();
        let select = parse_sql("SELECT region FROM sales HAVING region = 'north'").unwrap();
        let error = build(&select, &catalog).unwrap_err();
        assert!(error.to_string().contains("HAVING requires"), "{error}");
    }

    #[test]
    fn expands_star_against_the_join_scope() {
        let catalog = TestCatalog::sales();
        let select = parse_sql("SELECT * FROM sales").unwrap();
        let plan = build(&select, &catalog).unwrap();
        let LogicalPlan::Project { items, .. } = &plan else {
            panic!("expected project");
        };
        assert_eq!(items.len(), 3);
    }
}
