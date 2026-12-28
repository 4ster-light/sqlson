//! Logical plan rewrites.
//!
//! Three optimizations run before physical planning:
//!
//! 1. Predicate pushdown moves `WHERE` conjuncts into the scans or join inputs
//!    that produce their columns, so filters run as early as possible. The
//!    executor forwards supported scan conjuncts to storage through the
//!    `ScanRequest` seam and keeps a filter stream for residual predicates.
//! 2. Inner-join ordering flattens maximal inner-join regions, estimates leaf
//!    cardinalities from catalog statistics or deterministic heuristics, and
//!    rebuilds the tree so the smaller estimated input is the right-hand hash
//!    build side. Outer joins and their `ON` predicates are preserved.
//! 3. Projection pruning narrows each catalog scan to the columns its
//!    consumers need.
//!
//! Subquery plans embedded in expressions and derived/CTE relations are
//! optimized independently as separate query blocks.

use std::collections::BTreeSet;

use sqlson_parser::JoinType;
use sqlson_types::{Catalog, Error, Result};

use crate::logical::{
    ColumnId, LogicalExpr, LogicalPlan, OrderKey, Side, and_all, collect_column_ids, scan_schema,
    schema_has, side_use, split_conjuncts,
};

/// Applies every logical optimization.
pub(crate) fn optimize(plan: LogicalPlan, catalog: &dyn Catalog) -> Result<LogicalPlan> {
    let plan = push_filters(plan, catalog)?;
    let plan = crate::join_order::optimize(plan, catalog)?;
    prune(plan, &BTreeSet::new(), catalog)
}

fn push_filters(node: LogicalPlan, catalog: &dyn Catalog) -> Result<LogicalPlan> {
    match node {
        LogicalPlan::Filter { input, predicate } => {
            push_into(*input, split_conjuncts(&predicate), catalog)
        }
        LogicalPlan::Project { input, items } => Ok(LogicalPlan::Project {
            input: Box::new(push_filters(*input, catalog)?),
            items,
        }),
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => Ok(LogicalPlan::Aggregate {
            input: Box::new(push_filters(*input, catalog)?),
            group_by,
            aggregates,
        }),
        LogicalPlan::Join {
            left,
            right,
            join_type,
            left_keys,
            right_keys,
            filters,
        } => Ok(LogicalPlan::Join {
            left: Box::new(push_filters(*left, catalog)?),
            right: Box::new(push_filters(*right, catalog)?),
            join_type,
            left_keys,
            right_keys,
            filters,
        }),
        LogicalPlan::Sort {
            input,
            keys,
            dropped,
        } => Ok(LogicalPlan::Sort {
            input: Box::new(push_filters(*input, catalog)?),
            keys,
            dropped,
        }),
        LogicalPlan::Distinct { input } => Ok(LogicalPlan::Distinct {
            input: Box::new(push_filters(*input, catalog)?),
        }),
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => Ok(LogicalPlan::Limit {
            input: Box::new(push_filters(*input, catalog)?),
            limit,
            offset,
        }),
        LogicalPlan::SetOp {
            op,
            all,
            left,
            right,
        } => Ok(LogicalPlan::SetOp {
            op,
            all,
            left: Box::new(push_filters(*left, catalog)?),
            right: Box::new(push_filters(*right, catalog)?),
        }),
        empty @ LogicalPlan::EmptyRelation => Ok(empty),
        // The relation subplan is optimized independently during pruning.
        subquery @ LogicalPlan::SubqueryAlias { .. } => Ok(subquery),
        scan @ LogicalPlan::Scan { .. } => Ok(scan),
    }
}

fn push_into(
    node: LogicalPlan,
    pending: Vec<LogicalExpr>,
    catalog: &dyn Catalog,
) -> Result<LogicalPlan> {
    match node {
        LogicalPlan::Scan {
            table,
            alias,
            projection,
            mut filters,
        } => {
            filters.extend(pending);
            Ok(LogicalPlan::Scan {
                table,
                alias,
                projection,
                filters,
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
            let left_schema = left.schema(catalog)?;
            let right_schema = right.schema(catalog)?;
            let combined = left_schema.concat(&right_schema.nullable_all());

            let mut left_predicates = Vec::new();
            let mut right_predicates = Vec::new();
            let mut residuals = Vec::new();
            for conjunct in pending {
                match side_use(&conjunct, &left_schema, &right_schema, &combined)? {
                    Side::Left => left_predicates.push(conjunct),
                    Side::Right => right_predicates.push(conjunct),
                    Side::Both => residuals.push(conjunct),
                }
            }

            let (left, right, residuals) = match join_type {
                JoinType::Inner => (
                    push_into(*left, left_predicates, catalog)?,
                    push_into(*right, right_predicates, catalog)?,
                    residuals,
                ),
                JoinType::Left => {
                    // A predicate on the null-supplying side cannot be pushed
                    // into the right input without dropping the filter that
                    // removes unmatched left rows, so it stays above the join.
                    let mut kept = right_predicates;
                    kept.extend(residuals);
                    (push_into(*left, left_predicates, catalog)?, *right, kept)
                }
                JoinType::Right => {
                    // Mirror image of the LEFT case: only the preserved right
                    // side may absorb its predicates.
                    let mut kept = left_predicates;
                    kept.extend(residuals);
                    (*left, push_into(*right, right_predicates, catalog)?, kept)
                }
                // Both sides supply nulls, so nothing can be pushed through.
                JoinType::Full => {
                    let mut kept = left_predicates;
                    kept.extend(right_predicates);
                    kept.extend(residuals);
                    (*left, *right, kept)
                }
            };

            let join = LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                join_type,
                left_keys,
                right_keys,
                filters,
            };
            Ok(match and_all(residuals) {
                Some(predicate) => LogicalPlan::Filter {
                    input: Box::new(join),
                    predicate,
                },
                None => join,
            })
        }
        LogicalPlan::Filter { input, predicate } => {
            let mut pending = pending;
            pending.push(predicate);
            push_into(*input, pending, catalog)
        }
        other => {
            let plan = push_filters(other, catalog)?;
            Ok(match and_all(pending) {
                Some(predicate) => LogicalPlan::Filter {
                    input: Box::new(plan),
                    predicate,
                },
                None => plan,
            })
        }
    }
}

/// Optimizes subquery plans embedded in `expr`.
fn optimize_expr_subplans(expr: LogicalExpr, catalog: &dyn Catalog) -> Result<LogicalExpr> {
    match expr {
        LogicalExpr::ScalarSubquery { plan, data_type } => Ok(LogicalExpr::ScalarSubquery {
            plan: Box::new(optimize(*plan, catalog)?),
            data_type,
        }),
        LogicalExpr::Exists { plan } => Ok(LogicalExpr::Exists {
            plan: Box::new(optimize(*plan, catalog)?),
        }),
        LogicalExpr::InSubquery {
            expr,
            plan,
            negated,
            value_type,
        } => Ok(LogicalExpr::InSubquery {
            expr: Box::new(optimize_expr_subplans(*expr, catalog)?),
            plan: Box::new(optimize(*plan, catalog)?),
            negated,
            value_type,
        }),
        LogicalExpr::Unary { op, expr } => Ok(LogicalExpr::Unary {
            op,
            expr: Box::new(optimize_expr_subplans(*expr, catalog)?),
        }),
        LogicalExpr::Binary { op, left, right } => Ok(LogicalExpr::Binary {
            op,
            left: Box::new(optimize_expr_subplans(*left, catalog)?),
            right: Box::new(optimize_expr_subplans(*right, catalog)?),
        }),
        LogicalExpr::IsNull { expr, negated } => Ok(LogicalExpr::IsNull {
            expr: Box::new(optimize_expr_subplans(*expr, catalog)?),
            negated,
        }),
        LogicalExpr::Cast { expr, target } => Ok(LogicalExpr::Cast {
            expr: Box::new(optimize_expr_subplans(*expr, catalog)?),
            target,
        }),
        LogicalExpr::Function {
            name,
            distinct,
            args,
            filter,
        } => {
            let mut rewritten = Vec::with_capacity(args.len());
            for arg in args {
                rewritten.push(optimize_expr_subplans(arg, catalog)?);
            }
            let filter = match filter {
                Some(filter) => Some(Box::new(optimize_expr_subplans(*filter, catalog)?)),
                None => None,
            };
            Ok(LogicalExpr::Function {
                name,
                distinct,
                args: rewritten,
                filter,
            })
        }
        LogicalExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            let operand = match operand {
                Some(operand) => Some(Box::new(optimize_expr_subplans(*operand, catalog)?)),
                None => None,
            };
            let mut branches = Vec::with_capacity(when_then.len());
            for (when, then) in when_then {
                branches.push((
                    optimize_expr_subplans(when, catalog)?,
                    optimize_expr_subplans(then, catalog)?,
                ));
            }
            let else_expr = match else_expr {
                Some(else_expr) => Some(Box::new(optimize_expr_subplans(*else_expr, catalog)?)),
                None => None,
            };
            Ok(LogicalExpr::Case {
                operand,
                when_then: branches,
                else_expr,
            })
        }
        LogicalExpr::Like {
            expr,
            pattern,
            escape,
            negated,
            case_insensitive,
        } => Ok(LogicalExpr::Like {
            expr: Box::new(optimize_expr_subplans(*expr, catalog)?),
            pattern: Box::new(optimize_expr_subplans(*pattern, catalog)?),
            escape: match escape {
                Some(escape) => Some(Box::new(optimize_expr_subplans(*escape, catalog)?)),
                None => None,
            },
            negated,
            case_insensitive,
        }),
        LogicalExpr::Between {
            expr,
            low,
            high,
            negated,
        } => Ok(LogicalExpr::Between {
            expr: Box::new(optimize_expr_subplans(*expr, catalog)?),
            low: Box::new(optimize_expr_subplans(*low, catalog)?),
            high: Box::new(optimize_expr_subplans(*high, catalog)?),
            negated,
        }),
        LogicalExpr::InList {
            expr,
            list,
            negated,
        } => {
            let mut rewritten = Vec::with_capacity(list.len());
            for item in list {
                rewritten.push(optimize_expr_subplans(item, catalog)?);
            }
            Ok(LogicalExpr::InList {
                expr: Box::new(optimize_expr_subplans(*expr, catalog)?),
                list: rewritten,
                negated,
            })
        }
        other => Ok(other),
    }
}

fn optimize_opt_expr(
    expr: Option<LogicalExpr>,
    catalog: &dyn Catalog,
) -> Result<Option<LogicalExpr>> {
    match expr {
        Some(expr) => Ok(Some(optimize_expr_subplans(expr, catalog)?)),
        None => Ok(None),
    }
}

fn prune(
    node: LogicalPlan,
    required: &BTreeSet<ColumnId>,
    catalog: &dyn Catalog,
) -> Result<LogicalPlan> {
    match node {
        LogicalPlan::Scan {
            table,
            alias,
            projection,
            filters,
        } => {
            let schema = scan_schema(catalog, &table, &alias, &projection)?;
            let mut optimized_filters = Vec::with_capacity(filters.len());
            for filter in filters {
                optimized_filters.push(optimize_expr_subplans(filter, catalog)?);
            }
            let mut needed = required.clone();
            for filter in &optimized_filters {
                needed.extend(collect_column_ids(filter, &schema)?);
            }
            let mut kept = Vec::new();
            for (index, field) in schema.fields().iter().enumerate() {
                let id = ColumnId {
                    relation: field.relation.clone(),
                    name: field.name.clone(),
                };
                if needed.contains(&id) {
                    if let Some(original) = projection.get(index) {
                        kept.push(*original);
                    }
                }
            }
            if kept.is_empty() {
                // Every scan keeps one column so batches still carry a row
                // count, which is all count(*) needs.
                match projection.first() {
                    Some(first) => kept.push(*first),
                    None => {
                        return Err(Error::Internal(format!("table '{table}' has no columns")));
                    }
                }
            }
            Ok(LogicalPlan::Scan {
                table,
                alias,
                projection: kept,
                filters: optimized_filters,
            })
        }
        LogicalPlan::SubqueryAlias {
            input,
            alias,
            columns,
        } => {
            let input = optimize(*input, catalog)?;
            Ok(LogicalPlan::SubqueryAlias {
                input: Box::new(input),
                alias,
                columns,
            })
        }
        LogicalPlan::Project { input, items } => {
            let input_schema = input.schema(catalog)?;
            let mut optimized_items = Vec::with_capacity(items.len());
            let mut child_required = BTreeSet::new();
            for item in items {
                let expr = optimize_expr_subplans(item.expr, catalog)?;
                child_required.extend(collect_column_ids(&expr, &input_schema)?);
                optimized_items.push(crate::logical::ProjectionItem {
                    expr,
                    name: item.name,
                });
            }
            Ok(LogicalPlan::Project {
                input: Box::new(prune(*input, &child_required, catalog)?),
                items: optimized_items,
            })
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => {
            let input_schema = input.schema(catalog)?;
            let mut optimized_group = Vec::with_capacity(group_by.len());
            let mut child_required = BTreeSet::new();
            for key in group_by {
                let key = optimize_expr_subplans(key, catalog)?;
                child_required.extend(collect_column_ids(&key, &input_schema)?);
                optimized_group.push(key);
            }
            let mut optimized_aggregates = Vec::with_capacity(aggregates.len());
            for aggregate in aggregates {
                let argument = optimize_opt_expr(aggregate.argument, catalog)?;
                if let Some(argument) = &argument {
                    child_required.extend(collect_column_ids(argument, &input_schema)?);
                }
                let filter = optimize_opt_expr(aggregate.filter, catalog)?;
                if let Some(filter) = &filter {
                    child_required.extend(collect_column_ids(filter, &input_schema)?);
                }
                optimized_aggregates.push(crate::logical::AggregateCall {
                    function: aggregate.function,
                    distinct: aggregate.distinct,
                    argument,
                    filter,
                });
            }
            Ok(LogicalPlan::Aggregate {
                input: Box::new(prune(*input, &child_required, catalog)?),
                group_by: optimized_group,
                aggregates: optimized_aggregates,
            })
        }
        LogicalPlan::Filter { input, predicate } => {
            let input_schema = input.schema(catalog)?;
            let predicate = optimize_expr_subplans(predicate, catalog)?;
            let mut child_required = required.clone();
            child_required.extend(collect_column_ids(&predicate, &input_schema)?);
            Ok(LogicalPlan::Filter {
                input: Box::new(prune(*input, &child_required, catalog)?),
                predicate,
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
            let left_schema = left.schema(catalog)?;
            let right_schema = right.schema(catalog)?;
            let mut left_required = BTreeSet::new();
            let mut right_required = BTreeSet::new();
            for id in required {
                if schema_has(&left_schema, id) {
                    left_required.insert(id.clone());
                } else if schema_has(&right_schema, id) {
                    right_required.insert(id.clone());
                }
            }
            let mut optimized_left_keys = Vec::with_capacity(left_keys.len());
            let mut optimized_right_keys = Vec::with_capacity(right_keys.len());
            for (left_key, right_key) in left_keys.into_iter().zip(right_keys) {
                let left_key = optimize_expr_subplans(left_key, catalog)?;
                let right_key = optimize_expr_subplans(right_key, catalog)?;
                left_required.extend(collect_column_ids(&left_key, &left_schema)?);
                right_required.extend(collect_column_ids(&right_key, &right_schema)?);
                optimized_left_keys.push(left_key);
                optimized_right_keys.push(right_key);
            }
            // Residual ON predicates read from both sides.
            let combined = left_schema.concat(&right_schema);
            let mut optimized_filters = Vec::with_capacity(filters.len());
            for filter in filters {
                let filter = optimize_expr_subplans(filter, catalog)?;
                for id in collect_column_ids(&filter, &combined)? {
                    if schema_has(&left_schema, &id) {
                        left_required.insert(id);
                    } else if schema_has(&right_schema, &id) {
                        right_required.insert(id);
                    }
                }
                optimized_filters.push(filter);
            }
            Ok(LogicalPlan::Join {
                left: Box::new(prune(*left, &left_required, catalog)?),
                right: Box::new(prune(*right, &right_required, catalog)?),
                join_type,
                left_keys: optimized_left_keys,
                right_keys: optimized_right_keys,
                filters: optimized_filters,
            })
        }
        LogicalPlan::Sort {
            input,
            keys,
            dropped,
        } => {
            let input_schema = input.schema(catalog)?;
            let mut child_required = required.clone();
            let mut optimized_keys = Vec::with_capacity(keys.len());
            for key in keys {
                let key_expr = match key.key {
                    OrderKey::Ordinal(index) => OrderKey::Ordinal(index),
                    OrderKey::Expression(expr) => {
                        let expr = optimize_expr_subplans(expr, catalog)?;
                        child_required.extend(collect_column_ids(&expr, &input_schema)?);
                        OrderKey::Expression(expr)
                    }
                };
                optimized_keys.push(crate::logical::SortKey {
                    key: key_expr,
                    direction: key.direction,
                });
            }
            Ok(LogicalPlan::Sort {
                input: Box::new(prune(*input, &child_required, catalog)?),
                keys: optimized_keys,
                dropped,
            })
        }
        LogicalPlan::Distinct { input } => Ok(LogicalPlan::Distinct {
            input: Box::new(prune(*input, required, catalog)?),
        }),
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => Ok(LogicalPlan::Limit {
            input: Box::new(prune(*input, required, catalog)?),
            limit,
            offset,
        }),
        LogicalPlan::SetOp {
            op,
            all,
            left,
            right,
        } => Ok(LogicalPlan::SetOp {
            op,
            all,
            left: Box::new(prune(*left, &BTreeSet::new(), catalog)?),
            right: Box::new(prune(*right, &BTreeSet::new(), catalog)?),
        }),
        empty @ LogicalPlan::EmptyRelation => Ok(empty),
    }
}
