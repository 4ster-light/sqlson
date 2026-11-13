//! Logical plans and the translation from the parsed AST.
//!
//! Logical plans keep expressions symbolic. Column references are resolved and
//! turned into positions only when a physical plan is produced, which lets the
//! optimizer rewrite the tree without rewriting indices.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use sqlson_parser::{BinaryOp, ColumnRef, Expr, JoinType, OrderBy, Select, SortDirection};
use sqlson_types::{Catalog, DataType, Error, Field, Result, Schema};

use crate::expr::{AggregateFunction, bind, comparable, is_aggregate_name};

/// One item of a logical projection.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionItem {
    /// Expression to evaluate.
    pub expr: Expr,
    /// Output column name.
    pub name: String,
}

/// One aggregate call used by an aggregate node.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateCall {
    /// Aggregate function.
    pub function: AggregateFunction,
    /// Argument expression, or `None` for `count(*)`.
    pub argument: Option<Expr>,
}

impl AggregateCall {
    /// Builds a call from an aggregate function expression.
    fn from_expr(expr: &Expr) -> Result<Self> {
        let Expr::Function { name, args } = expr else {
            return Err(Error::Internal(
                "aggregate call must be a function expression".to_string(),
            ));
        };
        let function = AggregateFunction::parse(name)
            .ok_or_else(|| Error::Internal(format!("'{name}' is not an aggregate function")))?;
        let argument = match (function, args.as_slice()) {
            (AggregateFunction::Count, []) => None,
            (AggregateFunction::Count, [Expr::Wildcard]) => None,
            (_, [Expr::Wildcard]) => {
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
    Expression(Expr),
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
    /// Read a table, optionally decoding only some columns and applying
    /// pushed-down filters.
    Scan {
        /// Table name.
        table: String,
        /// Relation name used in expressions.
        alias: String,
        /// Indices into the table schema that the scan must produce.
        projection: Vec<usize>,
        /// Filters evaluated during the scan.
        filters: Vec<Expr>,
    },
    /// Filter rows by a predicate.
    Filter {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Predicate, which must be boolean.
        predicate: Expr,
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
        group_by: Vec<Expr>,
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
        left_keys: Vec<Expr>,
        /// Keys evaluated against the right input.
        right_keys: Vec<Expr>,
    },
    /// Sort all rows.
    Sort {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Sort keys.
        keys: Vec<SortKey>,
    },
    /// Keep at most `limit` rows.
    Limit {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Maximum number of rows.
        limit: usize,
    },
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
            Self::Filter { input, .. } => input.schema(catalog),
            Self::Project { input, items } => {
                let input_schema = input.schema(catalog)?;
                let mut fields = Vec::with_capacity(items.len());
                for item in items {
                    let bound = bind(&item.expr, &input_schema)?;
                    fields.push(Field::new(item.name.clone(), bound.data_type(), true));
                }
                Ok(Arc::new(Schema::new(fields)))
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
                }))
            }
            Self::Sort { input, .. } | Self::Limit { input, .. } => input.schema(catalog),
        }
    }

    /// Child plans, used by rules and plan displays.
    #[must_use]
    pub fn children(&self) -> Vec<&LogicalPlan> {
        match self {
            Self::Scan { .. } => Vec::new(),
            Self::Filter { input, .. }
            | Self::Project { input, .. }
            | Self::Aggregate { input, .. }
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
                ..
            } => {
                let keys = left_keys
                    .iter()
                    .zip(right_keys)
                    .map(|(left, right)| format!("{left} = {right}"))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                writeln!(f, "{indent}Join ({}) on {keys}", join_type.as_str())?;
            }
            Self::Sort { keys, .. } => {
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
                writeln!(f, "{indent}Sort [{keys}]")?;
            }
            Self::Limit { limit, .. } => writeln!(f, "{indent}Limit {limit}")?,
        }
        for child in self.children() {
            child.fmt_node(f, depth + 1)?;
        }
        Ok(())
    }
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

/// Schema of an aggregate node over `input_schema`.
fn aggregate_schema(
    input_schema: &Schema,
    group_by: &[Expr],
    aggregates: &[AggregateCall],
) -> Result<Arc<Schema>> {
    let mut fields = Vec::with_capacity(group_by.len() + aggregates.len());
    for (index, key) in group_by.iter().enumerate() {
        let bound = bind(key, input_schema)?;
        fields.push(Field::new(
            format!("__group_{index}"),
            bound.data_type(),
            true,
        ));
    }
    for (index, aggregate) in aggregates.iter().enumerate() {
        let argument_type = match &aggregate.argument {
            Some(argument) => bind(argument, input_schema)?.data_type(),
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

/// Builds the logical plan for a parsed statement.
pub fn build(select: &Select, catalog: &dyn Catalog) -> Result<LogicalPlan> {
    if select.distinct {
        return Err(Error::unsupported(
            "SELECT DISTINCT is not implemented; use GROUP BY over the selected columns",
        ));
    }

    let (mut plan, scope) = build_from(select, catalog)?;

    if let Some(selection) = &select.selection {
        let bound = bind(selection, &scope)?;
        if bound.data_type() != DataType::Boolean {
            return Err(Error::type_error(format!(
                "WHERE expects a boolean predicate, found {}",
                bound.data_type()
            )));
        }
        plan = LogicalPlan::Filter {
            input: Box::new(plan),
            predicate: selection.clone(),
        };
    }

    let items = expand_projection(&select.projection, &scope)?;
    let ordinal_items = items.clone();
    let has_aggregates = items.iter().any(|item| contains_aggregate(&item.expr));

    if has_aggregates || !select.group_by.is_empty() {
        for key in &select.group_by {
            if contains_aggregate(key) {
                return Err(Error::semantic(
                    "aggregate functions are not allowed in GROUP BY".to_string(),
                ));
            }
            bind(key, &scope)?;
        }
        let mut aggregates = Vec::new();
        for item in &items {
            collect_aggregates(&item.expr, &mut aggregates)?;
        }
        let aggregate_schema = aggregate_schema(&scope, &select.group_by, &aggregates)?;
        let mut rewritten = Vec::with_capacity(items.len());
        for item in items {
            let expr = rewrite_aggregate_expr(&item.expr, &select.group_by, &aggregates)?;
            bind(&expr, &aggregate_schema)?;
            rewritten.push(ProjectionItem {
                expr,
                name: item.name,
            });
        }
        let aggregate = LogicalPlan::Aggregate {
            input: Box::new(plan),
            group_by: select.group_by.clone(),
            aggregates,
        };
        plan = LogicalPlan::Project {
            input: Box::new(aggregate),
            items: rewritten,
        };
    } else {
        for item in &items {
            bind(&item.expr, &scope)?;
        }
        plan = LogicalPlan::Project {
            input: Box::new(plan),
            items,
        };
    }

    if !select.order_by.is_empty() {
        let project_schema = plan.schema(catalog)?;
        let mut keys = Vec::with_capacity(select.order_by.len());
        for order_by in &select.order_by {
            keys.push(resolve_order_key(
                order_by,
                &ordinal_items,
                &project_schema,
            )?);
        }
        plan = LogicalPlan::Sort {
            input: Box::new(plan),
            keys,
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

fn build_from(select: &Select, catalog: &dyn Catalog) -> Result<(LogicalPlan, Arc<Schema>)> {
    let from = &select.from;
    let alias = from.alias.clone().unwrap_or_else(|| from.name.clone());
    let full = catalog.table_schema(&from.name)?;
    let mut plan = LogicalPlan::Scan {
        table: from.name.clone(),
        alias: alias.clone(),
        projection: (0..full.len()).collect(),
        filters: Vec::new(),
    };
    let mut schema = plan.schema(catalog)?;

    for join in &select.joins {
        let right_alias = join
            .table
            .alias
            .clone()
            .unwrap_or_else(|| join.table.name.clone());
        let right_full = catalog.table_schema(&join.table.name)?;
        let right = LogicalPlan::Scan {
            table: join.table.name.clone(),
            alias: right_alias,
            projection: (0..right_full.len()).collect(),
            filters: Vec::new(),
        };
        let right_schema = right.schema(catalog)?;
        let (left_keys, right_keys) = extract_join_keys(&join.on, &schema, &right_schema)?;
        let combined = match join.join_type {
            JoinType::Inner => schema.concat(&right_schema),
            JoinType::Left => schema.concat(&right_schema.nullable_all()),
        };
        plan = LogicalPlan::Join {
            left: Box::new(plan),
            right: Box::new(right),
            join_type: join.join_type,
            left_keys,
            right_keys,
        };
        schema = Arc::new(combined);
    }

    Ok((plan, schema))
}

fn expand_projection(
    items: &[sqlson_parser::SelectItem],
    scope: &Schema,
) -> Result<Vec<ProjectionItem>> {
    let mut expanded = Vec::new();
    for item in items {
        if item.expr == Expr::Wildcard {
            if item.alias.is_some() {
                return Err(Error::semantic("'*' cannot have an alias".to_string()));
            }
            for field in scope.fields() {
                expanded.push(ProjectionItem {
                    expr: Expr::Column(ColumnRef {
                        relation: field.relation.clone(),
                        name: field.name.clone(),
                    }),
                    name: field.name.clone(),
                });
            }
        } else {
            let name = item.alias.clone().unwrap_or_else(|| item.expr.label());
            expanded.push(ProjectionItem {
                expr: item.expr.clone(),
                name,
            });
        }
    }
    if expanded.is_empty() {
        return Err(Error::semantic("the select list is empty".to_string()));
    }
    Ok(expanded)
}

fn resolve_order_key(
    order_by: &OrderBy,
    items: &[ProjectionItem],
    project_schema: &Schema,
) -> Result<SortKey> {
    if let Expr::Literal(sqlson_parser::Literal::Int64(ordinal)) = &order_by.expr {
        let index = usize::try_from(*ordinal)
            .ok()
            .and_then(|value| value.checked_sub(1))
            .filter(|index| *index < project_schema.len())
            .ok_or_else(|| {
                Error::semantic(format!(
                    "ORDER BY position {ordinal} is out of range; the result has {} columns",
                    project_schema.len()
                ))
            })?;
        return Ok(SortKey {
            key: OrderKey::Ordinal(index),
            direction: order_by.direction,
        });
    }

    if let Some(index) = items.iter().position(|item| item.expr == order_by.expr) {
        return Ok(SortKey {
            key: OrderKey::Ordinal(index),
            direction: order_by.direction,
        });
    }

    bind(&order_by.expr, project_schema).map_err(|error| {
        Error::unsupported(format!(
            "ORDER BY must reference an output column, an output alias or an ordinal: {error}"
        ))
    })?;
    Ok(SortKey {
        key: OrderKey::Expression(order_by.expr.clone()),
        direction: order_by.direction,
    })
}

fn extract_join_keys(on: &Expr, left: &Schema, right: &Schema) -> Result<(Vec<Expr>, Vec<Expr>)> {
    let combined = left.concat(&right.nullable_all());
    let mut left_keys = Vec::new();
    let mut right_keys = Vec::new();
    for conjunct in split_conjuncts(on) {
        let Expr::Binary {
            op: BinaryOp::Eq,
            left: left_expr,
            right: right_expr,
        } = &conjunct
        else {
            return Err(Error::unsupported(
                "only equality join conditions are supported; combine them with AND",
            ));
        };
        match (
            side_use(left_expr, left, right, &combined)?,
            side_use(right_expr, left, right, &combined)?,
        ) {
            (Side::Left, Side::Right) => {
                left_keys.push((**left_expr).clone());
                right_keys.push((**right_expr).clone());
            }
            (Side::Right, Side::Left) => {
                left_keys.push((**right_expr).clone());
                right_keys.push((**left_expr).clone());
            }
            _ => {
                return Err(Error::unsupported(
                    "each join condition must compare one left-side expression with one right-side expression",
                ));
            }
        }
    }
    if left_keys.is_empty() {
        return Err(Error::semantic(
            "join condition must contain at least one equality",
        ));
    }
    for (left_key, right_key) in left_keys.iter().zip(&right_keys) {
        let left_type = bind(left_key, left)?.data_type();
        let right_type = bind(right_key, right)?.data_type();
        if !comparable(left_type, right_type) {
            return Err(Error::type_error(format!(
                "join keys have incomparable types {left_type} and {right_type}"
            )));
        }
    }
    Ok((left_keys, right_keys))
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
    expr: &Expr,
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

fn collect_columns(expr: &Expr) -> Vec<&ColumnRef> {
    let mut columns = Vec::new();
    collect_columns_into(expr, &mut columns);
    columns
}

fn collect_columns_into<'a>(expr: &'a Expr, columns: &mut Vec<&'a ColumnRef>) {
    match expr {
        Expr::Column(column) => columns.push(column),
        Expr::Literal(_) | Expr::Wildcard => {}
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } => {
            collect_columns_into(expr, columns);
        }
        Expr::Binary { left, right, .. } => {
            collect_columns_into(left, columns);
            collect_columns_into(right, columns);
        }
        Expr::Function { args, .. } => {
            for arg in args {
                collect_columns_into(arg, columns);
            }
        }
    }
}

fn contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Function { name, args } => {
            is_aggregate_name(name) || args.iter().any(contains_aggregate)
        }
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } => contains_aggregate(expr),
        Expr::Binary { left, right, .. } => contains_aggregate(left) || contains_aggregate(right),
        Expr::Literal(_) | Expr::Column(_) | Expr::Wildcard => false,
    }
}

fn collect_aggregates(expr: &Expr, aggregates: &mut Vec<AggregateCall>) -> Result<()> {
    match expr {
        Expr::Function { name, args } if is_aggregate_name(name) => {
            let call = AggregateCall::from_expr(expr)?;
            if !aggregates.contains(&call) {
                aggregates.push(call);
            }
            Ok(())
        }
        Expr::Function { args, .. } => {
            for arg in args {
                collect_aggregates(arg, aggregates)?;
            }
            Ok(())
        }
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } => {
            collect_aggregates(expr, aggregates)
        }
        Expr::Binary { left, right, .. } => {
            collect_aggregates(left, aggregates)?;
            collect_aggregates(right, aggregates)
        }
        Expr::Literal(_) | Expr::Column(_) | Expr::Wildcard => Ok(()),
    }
}

fn rewrite_aggregate_expr(
    expr: &Expr,
    group_by: &[Expr],
    aggregates: &[AggregateCall],
) -> Result<Expr> {
    if let Some(index) = group_by.iter().position(|key| key == expr) {
        return Ok(Expr::Column(ColumnRef {
            relation: None,
            name: format!("__group_{index}"),
        }));
    }
    match expr {
        Expr::Function { name, .. } if is_aggregate_name(name) => {
            let call = AggregateCall::from_expr(expr)?;
            let index = aggregates
                .iter()
                .position(|candidate| *candidate == call)
                .ok_or_else(|| Error::Internal("aggregate call was not collected".to_string()))?;
            Ok(Expr::Column(ColumnRef {
                relation: None,
                name: format!("__agg_{index}"),
            }))
        }
        Expr::Column(column) => Err(Error::semantic(format!(
            "column '{column}' must appear in GROUP BY or be used in an aggregate function"
        ))),
        Expr::Wildcard => Err(Error::semantic(
            "'*' is not allowed in a grouped select list".to_string(),
        )),
        Expr::Literal(_) => Ok(expr.clone()),
        Expr::Unary { op, expr } => Ok(Expr::Unary {
            op: *op,
            expr: Box::new(rewrite_aggregate_expr(expr, group_by, aggregates)?),
        }),
        Expr::Binary { op, left, right } => Ok(Expr::Binary {
            op: *op,
            left: Box::new(rewrite_aggregate_expr(left, group_by, aggregates)?),
            right: Box::new(rewrite_aggregate_expr(right, group_by, aggregates)?),
        }),
        Expr::IsNull { expr, negated } => Ok(Expr::IsNull {
            expr: Box::new(rewrite_aggregate_expr(expr, group_by, aggregates)?),
            negated: *negated,
        }),
        Expr::Function { name, args } => Ok(Expr::Function {
            name: name.clone(),
            args: args
                .iter()
                .map(|arg| rewrite_aggregate_expr(arg, group_by, aggregates))
                .collect::<Result<Vec<_>>>()?,
        }),
    }
}

/// Splits a predicate into its `AND` conjuncts.
pub(crate) fn split_conjuncts(expr: &Expr) -> Vec<Expr> {
    match expr {
        Expr::Binary {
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
pub(crate) fn and_all(conjuncts: Vec<Expr>) -> Option<Expr> {
    conjuncts.into_iter().reduce(|left, right| Expr::Binary {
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
pub(crate) fn collect_column_ids(expr: &Expr, schema: &Schema) -> Result<BTreeSet<ColumnId>> {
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
            Expr::Column(ColumnRef {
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
    fn rejects_order_by_input_columns() {
        let catalog = TestCatalog::sales();
        let select = parse_sql("SELECT region FROM sales ORDER BY amount").unwrap();
        let error = build(&select, &catalog).unwrap_err();
        assert!(error.to_string().contains("ORDER BY"), "{error}");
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
