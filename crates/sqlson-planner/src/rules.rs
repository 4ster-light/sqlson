//! Logical plan rewrites.
//!
//! Two optimizations run before physical planning:
//!
//! 1. Predicate pushdown moves `WHERE` conjuncts into the scans or join inputs
//!    that produce their columns, so filters run as early as possible. The
//!    executor forwards supported scan conjuncts to storage through the
//!    `ScanRequest` seam and keeps a filter stream for residual predicates.
//! 2. Projection pruning narrows each catalog scan to the columns its
//!    consumers need.

use std::collections::BTreeSet;

use sqlson_parser::{Expr, JoinType};
use sqlson_types::{Catalog, Error, Result};

use crate::logical::{
    ColumnId, LogicalPlan, Side, and_all, collect_column_ids, scan_schema, schema_has, side_use,
    split_conjuncts,
};

/// Applies every logical optimization.
pub(crate) fn optimize(plan: LogicalPlan, catalog: &dyn Catalog) -> Result<LogicalPlan> {
    let plan = push_filters(plan, catalog)?;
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
        LogicalPlan::Limit { input, limit } => Ok(LogicalPlan::Limit {
            input: Box::new(push_filters(*input, catalog)?),
            limit,
        }),
        scan => Ok(scan),
    }
}

fn push_into(node: LogicalPlan, pending: Vec<Expr>, catalog: &dyn Catalog) -> Result<LogicalPlan> {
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
            let mut needed = required.clone();
            for filter in &filters {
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
                filters,
            })
        }
        LogicalPlan::Project { input, items } => {
            let input_schema = input.schema(catalog)?;
            let mut child_required = BTreeSet::new();
            for item in &items {
                child_required.extend(collect_column_ids(&item.expr, &input_schema)?);
            }
            Ok(LogicalPlan::Project {
                input: Box::new(prune(*input, &child_required, catalog)?),
                items,
            })
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => {
            let input_schema = input.schema(catalog)?;
            let mut child_required = BTreeSet::new();
            for key in &group_by {
                child_required.extend(collect_column_ids(key, &input_schema)?);
            }
            for aggregate in &aggregates {
                if let Some(argument) = &aggregate.argument {
                    child_required.extend(collect_column_ids(argument, &input_schema)?);
                }
            }
            Ok(LogicalPlan::Aggregate {
                input: Box::new(prune(*input, &child_required, catalog)?),
                group_by,
                aggregates,
            })
        }
        LogicalPlan::Filter { input, predicate } => {
            let input_schema = input.schema(catalog)?;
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
            for key in &left_keys {
                left_required.extend(collect_column_ids(key, &left_schema)?);
            }
            for key in &right_keys {
                right_required.extend(collect_column_ids(key, &right_schema)?);
            }
            // Residual ON predicates read from both sides.
            let combined = left_schema.concat(&right_schema);
            for filter in &filters {
                for id in collect_column_ids(filter, &combined)? {
                    if schema_has(&left_schema, &id) {
                        left_required.insert(id);
                    } else if schema_has(&right_schema, &id) {
                        right_required.insert(id);
                    }
                }
            }
            Ok(LogicalPlan::Join {
                left: Box::new(prune(*left, &left_required, catalog)?),
                right: Box::new(prune(*right, &right_required, catalog)?),
                join_type,
                left_keys,
                right_keys,
                filters,
            })
        }
        LogicalPlan::Sort {
            input,
            keys,
            dropped,
        } => {
            let input_schema = input.schema(catalog)?;
            let mut child_required = required.clone();
            for key in &keys {
                if let crate::logical::OrderKey::Expression(expr) = &key.key {
                    child_required.extend(collect_column_ids(expr, &input_schema)?);
                }
            }
            Ok(LogicalPlan::Sort {
                input: Box::new(prune(*input, &child_required, catalog)?),
                keys,
                dropped,
            })
        }
        LogicalPlan::Distinct { input } => Ok(LogicalPlan::Distinct {
            input: Box::new(prune(*input, required, catalog)?),
        }),
        LogicalPlan::Limit { input, limit } => Ok(LogicalPlan::Limit {
            input: Box::new(prune(*input, required, catalog)?),
            limit,
        }),
    }
}
