//! Inner-join order and build-side selection.
//!
//! Inner joins are associative and commutative, so a maximal region of inner
//! joins can be planned as one reorderable unit:
//!
//! 1. Flatten the region into its input leaves and the conjunction of every
//!    `ON` predicate (equality keys and residual filters).
//! 2. Estimate each leaf's cardinality from [`Catalog::table_statistics`] when
//!    available, falling back to deterministic row and selectivity heuristics.
//! 3. Greedily add the next input that produces the smallest estimated
//!    intermediate, and place the smaller input on the right (the hash build
//!    side used by the executor).
//!
//! Predicates are attached to the first join whose input set contains every
//! referenced leaf. Cross-side equalities become hash keys; everything else
//! stays a residual `ON` filter. Outer joins are barriers: their operand order
//! and predicates are preserved, while inner-join regions inside either input
//! are still optimized recursively.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::sync::Arc;

use sqlson_parser::{BinaryOp, JoinType, Literal, SetOperator, UnaryOp};
use sqlson_types::{Catalog, Error, Result, Schema};

use crate::logical::{LogicalExpr, LogicalPlan, Side, collect_columns, side_use, split_conjuncts};

/// Heuristic row count for a scan when the catalog has no statistics.
const DEFAULT_TABLE_ROWS: f64 = 1_000.0;
/// Estimated fraction of rows surviving an equality predicate.
const EQUALITY_SELECTIVITY: f64 = 0.1;
/// Estimated fraction of rows surviving a range predicate.
const RANGE_SELECTIVITY: f64 = 1.0 / 3.0;
/// Estimated fraction of rows surviving an unclassified predicate.
const DEFAULT_SELECTIVITY: f64 = 0.5;

/// Optimizes every inner-join region in `plan`, preserving outer joins.
pub(crate) fn optimize(plan: LogicalPlan, catalog: &dyn Catalog) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            join_type,
            left_keys,
            right_keys,
            filters,
        } => {
            if join_type == JoinType::Inner {
                let mut leaves = Vec::new();
                let mut predicates = Vec::new();
                collect_region(
                    LogicalPlan::Join {
                        left,
                        right,
                        join_type,
                        left_keys,
                        right_keys,
                        filters,
                    },
                    &mut leaves,
                    &mut predicates,
                )?;
                let leaves = leaves
                    .into_iter()
                    .map(|leaf| optimize(leaf, catalog))
                    .collect::<Result<Vec<_>>>()?;
                rebuild_region(leaves, predicates, catalog)
            } else {
                Ok(LogicalPlan::Join {
                    left: Box::new(optimize(*left, catalog)?),
                    right: Box::new(optimize(*right, catalog)?),
                    join_type,
                    left_keys,
                    right_keys,
                    filters,
                })
            }
        }
        LogicalPlan::Filter { input, predicate } => Ok(LogicalPlan::Filter {
            input: Box::new(optimize(*input, catalog)?),
            predicate,
        }),
        LogicalPlan::Project { input, items } => Ok(LogicalPlan::Project {
            input: Box::new(optimize(*input, catalog)?),
            items,
        }),
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => Ok(LogicalPlan::Aggregate {
            input: Box::new(optimize(*input, catalog)?),
            group_by,
            aggregates,
        }),
        LogicalPlan::Sort {
            input,
            keys,
            dropped,
        } => Ok(LogicalPlan::Sort {
            input: Box::new(optimize(*input, catalog)?),
            keys,
            dropped,
        }),
        LogicalPlan::Distinct { input } => Ok(LogicalPlan::Distinct {
            input: Box::new(optimize(*input, catalog)?),
        }),
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => Ok(LogicalPlan::Limit {
            input: Box::new(optimize(*input, catalog)?),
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
            left: Box::new(optimize(*left, catalog)?),
            right: Box::new(optimize(*right, catalog)?),
        }),
        LogicalPlan::SubqueryAlias {
            input,
            alias,
            columns,
        } => Ok(LogicalPlan::SubqueryAlias {
            input: Box::new(optimize(*input, catalog)?),
            alias,
            columns,
        }),
        scan => Ok(scan),
    }
}

/// Flattens an inner-join region into leaves and logical predicates.
fn collect_region(
    node: LogicalPlan,
    leaves: &mut Vec<LogicalPlan>,
    predicates: &mut Vec<LogicalExpr>,
) -> Result<()> {
    match node {
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner,
            left_keys,
            right_keys,
            filters,
        } => {
            collect_region(*left, leaves, predicates)?;
            collect_region(*right, leaves, predicates)?;
            if left_keys.len() != right_keys.len() {
                return Err(Error::Internal(
                    "join key lists have different lengths".to_string(),
                ));
            }
            for (left_key, right_key) in left_keys.into_iter().zip(right_keys) {
                predicates.push(LogicalExpr::Binary {
                    op: BinaryOp::Eq,
                    left: Box::new(left_key),
                    right: Box::new(right_key),
                });
            }
            for filter in filters {
                predicates.extend(split_conjuncts(&filter));
            }
            Ok(())
        }
        other => {
            leaves.push(other);
            Ok(())
        }
    }
}

/// Rebuilds an inner-join region from its optimized leaves and predicates.
fn rebuild_region(
    leaves: Vec<LogicalPlan>,
    predicates: Vec<LogicalExpr>,
    catalog: &dyn Catalog,
) -> Result<LogicalPlan> {
    if leaves.len() < 2 {
        return Err(Error::Internal(
            "inner join region has fewer than two inputs".to_string(),
        ));
    }

    let schemas = leaves
        .iter()
        .map(|leaf| leaf.schema(catalog))
        .collect::<Result<Vec<Arc<Schema>>>>()?;
    let predicate_leaves = predicates
        .iter()
        .map(|predicate| referenced_leaves(predicate, &schemas))
        .collect::<Result<Vec<_>>>()?;
    let estimates = leaves
        .iter()
        .map(|leaf| estimate_plan(leaf, catalog))
        .collect::<Vec<_>>();

    let mut leaf_slots = leaves.into_iter().map(Some).collect::<Vec<_>>();
    let mut remaining: Vec<usize> = (0..leaf_slots.len()).collect();
    let mut placed = vec![false; predicates.len()];

    let start = (0..leaf_slots.len())
        .min_by(|&left, &right| {
            estimates[left]
                .total_cmp(&estimates[right])
                .then_with(|| left.cmp(&right))
        })
        .ok_or_else(|| Error::Internal("inner join region has no inputs".to_string()))?;
    remaining.retain(|index| *index != start);
    let start_plan = take_leaf(&mut leaf_slots, start)?;
    let mut current_plan = start_plan;
    let mut current_set = BTreeSet::from([start]);
    let mut current_rows = estimates[start];

    while !remaining.is_empty() {
        let mut best: Option<(usize, f64, Vec<usize>)> = None;
        for &candidate in &remaining {
            let mut candidate_set = current_set.clone();
            candidate_set.insert(candidate);
            let mut eligible = Vec::new();
            let mut combined_selectivity = 1.0;
            for (predicate_index, referenced) in predicate_leaves.iter().enumerate() {
                if !placed[predicate_index] && referenced.is_subset(&candidate_set) {
                    combined_selectivity *= selectivity(&predicates[predicate_index]);
                    eligible.push(predicate_index);
                }
            }
            let new_rows = clamp_estimate(
                current_rows * estimates[candidate] * clamp_selectivity(combined_selectivity),
            );
            let replace = match &best {
                None => true,
                Some((best_index, best_rows, _)) => match new_rows.total_cmp(best_rows) {
                    Ordering::Less => true,
                    Ordering::Greater => false,
                    Ordering::Equal => {
                        match estimates[candidate].total_cmp(&estimates[*best_index]) {
                            Ordering::Less => true,
                            Ordering::Greater => false,
                            Ordering::Equal => candidate < *best_index,
                        }
                    }
                },
            };
            if replace {
                best = Some((candidate, new_rows, eligible));
            }
        }

        let (candidate, new_rows, eligible) = best.ok_or_else(|| {
            Error::Internal("inner join region had no remaining input".to_string())
        })?;
        let position = remaining
            .iter()
            .position(|index| *index == candidate)
            .ok_or_else(|| Error::Internal("selected join input is missing".to_string()))?;
        remaining.remove(position);
        let candidate_plan = take_leaf(&mut leaf_slots, candidate)?;
        let candidate_rows = estimates[candidate];

        // The executor hashes the right input, so keep the smaller estimated
        // side on the right. Equal estimates put the new leaf on the build
        // side, keeping the current tree as the probe input.
        let (left_plan, right_plan) = if candidate_rows <= current_rows {
            (current_plan, candidate_plan)
        } else {
            (candidate_plan, current_plan)
        };
        let left_schema = left_plan.schema(catalog)?;
        let right_schema = right_plan.schema(catalog)?;
        let combined_schema = left_schema.concat(&right_schema);
        let mut left_keys = Vec::new();
        let mut right_keys = Vec::new();
        let mut filters = Vec::new();
        for predicate_index in eligible {
            placed[predicate_index] = true;
            let predicate = &predicates[predicate_index];
            if let Some((left_key, right_key)) =
                split_equi_key(predicate, &left_schema, &right_schema, &combined_schema)?
            {
                left_keys.push(left_key);
                right_keys.push(right_key);
            } else {
                filters.push(predicate.clone());
            }
        }

        current_plan = LogicalPlan::Join {
            left: Box::new(left_plan),
            right: Box::new(right_plan),
            join_type: JoinType::Inner,
            left_keys,
            right_keys,
            filters,
        };
        current_set.insert(candidate);
        current_rows = new_rows;
    }

    if let Some(unplaced) = placed.iter().position(|is_placed| !is_placed) {
        return Err(Error::Internal(format!(
            "join predicate {} was not assigned to an input",
            unplaced + 1
        )));
    }
    Ok(current_plan)
}

fn take_leaf(slots: &mut [Option<LogicalPlan>], index: usize) -> Result<LogicalPlan> {
    slots
        .get_mut(index)
        .and_then(Option::take)
        .ok_or_else(|| Error::Internal(format!("join input {index} was already consumed")))
}

/// The leaves referenced by `predicate`, resolved by relation/column name.
fn referenced_leaves(predicate: &LogicalExpr, schemas: &[Arc<Schema>]) -> Result<BTreeSet<usize>> {
    let mut referenced = BTreeSet::new();
    for column in collect_columns(predicate) {
        let matches: Vec<usize> = schemas
            .iter()
            .enumerate()
            .filter(|(_, schema)| {
                schema
                    .index_of(column.relation.as_deref(), &column.name)
                    .is_ok()
            })
            .map(|(index, _)| index)
            .collect();
        match matches.as_slice() {
            [index] => {
                referenced.insert(*index);
            }
            [] => {
                if let Some(schema) = schemas.first() {
                    schema.index_of(column.relation.as_deref(), &column.name)?;
                }
                return Err(Error::semantic(format!("unknown column '{column}'")));
            }
            _ => {
                return Err(Error::semantic(format!(
                    "ambiguous column '{column}'; qualify it with a table name"
                )));
            }
        }
    }
    Ok(referenced)
}

/// Splits an equality predicate into ordered hash keys when its operands
/// resolve to different join inputs.
fn split_equi_key(
    predicate: &LogicalExpr,
    left: &Schema,
    right: &Schema,
    combined: &Schema,
) -> Result<Option<(LogicalExpr, LogicalExpr)>> {
    let LogicalExpr::Binary {
        op: BinaryOp::Eq,
        left: left_expr,
        right: right_expr,
    } = predicate
    else {
        return Ok(None);
    };
    let left_side = side_use(left_expr, left, right, combined)?;
    let right_side = side_use(right_expr, left, right, combined)?;
    match (left_side, right_side) {
        (Side::Left, Side::Right) => Ok(Some(((**left_expr).clone(), (**right_expr).clone()))),
        (Side::Right, Side::Left) => Ok(Some(((**right_expr).clone(), (**left_expr).clone()))),
        _ => Ok(None),
    }
}

/// Estimated fraction of rows satisfying `expr`.
fn selectivity(expr: &LogicalExpr) -> f64 {
    let estimate = match expr {
        LogicalExpr::Binary {
            op: BinaryOp::And,
            left,
            right,
        } => selectivity(left) * selectivity(right),
        LogicalExpr::Binary {
            op: BinaryOp::Or,
            left,
            right,
        } => {
            let left = selectivity(left);
            let right = selectivity(right);
            left + right - left * right
        }
        LogicalExpr::Binary {
            op: BinaryOp::Eq, ..
        } => EQUALITY_SELECTIVITY,
        LogicalExpr::Binary {
            op: BinaryOp::NotEq,
            ..
        } => 1.0 - EQUALITY_SELECTIVITY,
        LogicalExpr::Binary { op, .. } if op.is_comparison() => RANGE_SELECTIVITY,
        LogicalExpr::Unary {
            op: UnaryOp::Not,
            expr,
        } => 1.0 - selectivity(expr),
        LogicalExpr::IsNull { negated, .. } => {
            if *negated {
                0.9
            } else {
                0.1
            }
        }
        LogicalExpr::Literal(Literal::Boolean(true)) => 1.0,
        LogicalExpr::Literal(Literal::Boolean(false) | Literal::Null) => 0.0,
        _ => DEFAULT_SELECTIVITY,
    };
    clamp_selectivity(estimate)
}

fn clamp_selectivity(value: f64) -> f64 {
    if value.is_nan() {
        0.0
    } else {
        value.clamp(0.0, 1.0)
    }
}

fn clamp_estimate(rows: f64) -> f64 {
    if rows.is_nan() {
        0.0
    } else if rows.is_finite() {
        rows.max(0.0)
    } else if rows.is_sign_positive() {
        f64::MAX
    } else {
        0.0
    }
}

fn join_selectivity(key_count: usize, filters: &[LogicalExpr]) -> f64 {
    let key_selectivity = EQUALITY_SELECTIVITY.powi(i32::try_from(key_count).unwrap_or(i32::MAX));
    filters
        .iter()
        .fold(key_selectivity, |current, filter| {
            current * selectivity(filter)
        })
        .clamp(0.0, 1.0)
}

/// Deterministic cardinality estimate for a logical subplan.
fn estimate_plan(node: &LogicalPlan, catalog: &dyn Catalog) -> f64 {
    match node {
        LogicalPlan::Scan { table, filters, .. } => {
            let base_rows = catalog
                .table_statistics(table)
                .ok()
                .flatten()
                .map_or(DEFAULT_TABLE_ROWS, |stats| stats.row_count as f64);
            filters.iter().fold(base_rows, |rows, filter| {
                clamp_estimate(rows * selectivity(filter))
            })
        }
        LogicalPlan::Filter { input, predicate } => {
            clamp_estimate(estimate_plan(input, catalog) * selectivity(predicate))
        }
        LogicalPlan::Project { input, .. } => estimate_plan(input, catalog),
        LogicalPlan::SubqueryAlias { input, .. } => estimate_plan(input, catalog),
        LogicalPlan::Aggregate {
            input, group_by, ..
        } => {
            let input_rows = estimate_plan(input, catalog);
            if group_by.is_empty() {
                1.0
            } else {
                clamp_estimate(input_rows * 0.1).max(if input_rows > 0.0 { 1.0 } else { 0.0 })
            }
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            left_keys,
            filters,
            ..
        } => {
            let left_rows = estimate_plan(left, catalog);
            let right_rows = estimate_plan(right, catalog);
            let inner_rows =
                clamp_estimate(left_rows * right_rows * join_selectivity(left_keys.len(), filters));
            match join_type {
                JoinType::Inner => inner_rows,
                JoinType::Left => left_rows.max(inner_rows),
                JoinType::Right => right_rows.max(inner_rows),
                JoinType::Full => (left_rows + right_rows).max(inner_rows),
            }
        }
        LogicalPlan::Sort { input, .. } | LogicalPlan::Distinct { input } => {
            estimate_plan(input, catalog)
        }
        LogicalPlan::EmptyRelation => 1.0,
        LogicalPlan::SetOp {
            op, left, right, ..
        } => {
            let left_rows = estimate_plan(left, catalog);
            let right_rows = estimate_plan(right, catalog);
            match op {
                SetOperator::Union => clamp_estimate(left_rows + right_rows),
                SetOperator::Intersect => clamp_estimate(left_rows.min(right_rows)),
                SetOperator::Except => left_rows,
            }
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => {
            let rows = (estimate_plan(input, catalog) - *offset as f64).max(0.0);
            match limit {
                Some(limit) => rows.min(*limit as f64),
                None => rows,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;
    use crate::test_catalog::TestCatalog;
    use crate::{PhysicalPlan, plan};
    use sqlson_parser::{JoinType, parse_sql};

    fn plan_with(catalog: &dyn Catalog, sql: &str) -> PhysicalPlan {
        let select = parse_sql(sql).unwrap();
        plan(&select, catalog).unwrap()
    }

    fn find_join(plan: &PhysicalPlan) -> &PhysicalPlan {
        if matches!(plan, PhysicalPlan::HashJoin { .. }) {
            return plan;
        }
        for child in plan.children() {
            if has_join(child) {
                return find_join(child);
            }
        }
        panic!("expected a hash join in {}", plan.node_name());
    }

    fn has_join(plan: &PhysicalPlan) -> bool {
        matches!(plan, PhysicalPlan::HashJoin { .. })
            || plan.children().iter().any(|child| has_join(child))
    }

    fn join_parts(plan: &PhysicalPlan) -> (&PhysicalPlan, &PhysicalPlan, JoinType) {
        match find_join(plan) {
            PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                ..
            } => (left, right, *join_type),
            other => panic!("expected hash join, found {}", other.node_name()),
        }
    }

    fn scan_table(plan: &PhysicalPlan) -> Option<&str> {
        match plan {
            PhysicalPlan::Scan { table, .. } => Some(table.as_str()),
            _ => None,
        }
    }

    #[test]
    fn uses_statistics_to_put_the_smaller_input_on_the_build_side() {
        let catalog = TestCatalog::sales().with_row_counts(&[("sales", 1_000), ("regions", 10)]);
        let plan = plan_with(
            &catalog,
            "SELECT s.region FROM regions r JOIN sales s ON s.region = r.code",
        );
        let (left, right, join_type) = join_parts(&plan);
        assert_eq!(join_type, JoinType::Inner);
        assert_eq!(scan_table(left), Some("sales"));
        assert_eq!(scan_table(right), Some("regions"));
        let explained = plan.to_string();
        assert!(
            explained.contains("HashJoin (INNER) build=right"),
            "{explained}"
        );
    }

    #[test]
    fn selects_join_order_from_estimated_cardinalities() {
        let catalog = TestCatalog::sales().with_row_counts(&[
            ("sales", 1_000),
            ("products", 50),
            ("regions", 10),
        ]);
        let plan = plan_with(
            &catalog,
            "SELECT s.region FROM sales s \
             JOIN products p ON s.region = p.category \
             JOIN regions r ON p.product = r.name",
        );
        let (left, right, join_type) = join_parts(&plan);
        assert_eq!(join_type, JoinType::Inner);
        assert_eq!(scan_table(left), Some("sales"));
        let (inner_left, inner_right, inner_type) = join_parts(right);
        assert_eq!(inner_type, JoinType::Inner);
        assert_eq!(scan_table(inner_left), Some("products"));
        assert_eq!(scan_table(inner_right), Some("regions"));
    }

    #[test]
    fn falls_back_to_deterministic_selectivity_without_statistics() {
        let catalog = TestCatalog::sales();
        let sql = "SELECT s.region FROM regions r JOIN sales s ON s.region = r.code \
                   WHERE s.amount > 10 AND s.amount < 20";
        let plan = plan_with(&catalog, sql);
        let (left, right, join_type) = join_parts(&plan);
        assert_eq!(join_type, JoinType::Inner);
        assert_eq!(scan_table(left), Some("regions"));
        assert_eq!(scan_table(right), Some("sales"));

        let again = plan_with(&catalog, sql);
        assert_eq!(plan.to_string(), again.to_string());
    }

    #[test]
    fn preserves_outer_join_operand_order() {
        let catalog = TestCatalog::sales().with_row_counts(&[("sales", 1_000), ("regions", 10)]);
        let plan = plan_with(
            &catalog,
            "SELECT r.name FROM regions r LEFT JOIN sales s ON r.code = s.region",
        );
        let (left, right, join_type) = join_parts(&plan);
        assert_eq!(join_type, JoinType::Left);
        assert_eq!(scan_table(left), Some("regions"));
        assert_eq!(scan_table(right), Some("sales"));
        let explained = plan.to_string();
        assert!(
            explained.contains("HashJoin (LEFT) build=right"),
            "{explained}"
        );

        let plan = plan_with(
            &catalog,
            "SELECT s.region FROM sales s RIGHT JOIN regions r ON r.code = s.region",
        );
        let (left, right, join_type) = join_parts(&plan);
        assert_eq!(join_type, JoinType::Right);
        assert_eq!(scan_table(left), Some("sales"));
        assert_eq!(scan_table(right), Some("regions"));
    }

    #[test]
    fn keeps_an_inner_join_distinct_from_an_outer_join_leaf() {
        let catalog = TestCatalog::sales().with_row_counts(&[
            ("sales", 1_000),
            ("regions", 10),
            ("products", 50),
        ]);
        let plan = plan_with(
            &catalog,
            "SELECT r.code FROM regions r \
             LEFT JOIN sales s ON r.code = s.region \
             JOIN products p ON s.region = p.category",
        );
        let (inner_left, inner_right, join_type) = join_parts(&plan);
        assert_eq!(join_type, JoinType::Inner);
        let (outer_side, other_side) = if has_outer_join(inner_left) {
            (inner_left, inner_right)
        } else {
            (inner_right, inner_left)
        };
        assert!(has_outer_join(outer_side));
        assert_eq!(scan_table(other_side), Some("products"));
        match find_outer_join(outer_side) {
            PhysicalPlan::HashJoin { join_type, .. } => assert_eq!(*join_type, JoinType::Left),
            other => panic!("expected outer join, found {}", other.node_name()),
        }
    }

    #[test]
    fn orders_joins_over_derived_tables_and_ctes() {
        let catalog = TestCatalog::sales().with_row_counts(&[("sales", 1_000), ("regions", 10)]);
        let plan = plan_with(
            &catalog,
            "SELECT d.region FROM \
             (SELECT region, amount FROM sales WHERE amount > 5) d \
             JOIN regions r ON d.region = r.code",
        );
        let explained = plan.to_string();
        assert!(
            explained.contains("HashJoin (INNER) build=right"),
            "{explained}"
        );
        let (left, right, join_type) = join_parts(&plan);
        assert_eq!(join_type, JoinType::Inner);
        assert!(
            matches!(left, PhysicalPlan::SubqueryAlias { .. }),
            "{explained}"
        );
        assert_eq!(scan_table(right), Some("regions"));

        let cte = plan_with(
            &catalog,
            "WITH filtered AS (\
               SELECT region, amount FROM sales WHERE amount > 5\
             ) SELECT f.region FROM filtered f JOIN regions r ON f.region = r.code",
        );
        let explained = cte.to_string();
        assert!(
            explained.contains("HashJoin (INNER) build=right"),
            "{explained}"
        );
    }

    #[test]
    fn preserves_correlated_subquery_predicates_while_reordering() {
        let catalog = TestCatalog::sales().with_row_counts(&[
            ("sales", 1_000),
            ("regions", 10),
            ("products", 50),
        ]);
        let plan = plan_with(
            &catalog,
            "SELECT s.region FROM sales s JOIN regions r \
             ON s.region = r.code \
             AND EXISTS (\
               SELECT 1 FROM products p WHERE p.category = r.name\
             )",
        );
        let explained = plan.to_string();
        assert!(
            explained.contains("HashJoin (INNER) build=right"),
            "{explained}"
        );
        let PhysicalPlan::HashJoin { filter, .. } = find_join(&plan) else {
            panic!("expected a hash join in {explained}");
        };
        let filter = filter.as_ref().expect("correlated residual filter");
        assert!(filter.to_string().contains("EXISTS (subquery)"), "{filter}");
    }

    fn has_outer_join(plan: &PhysicalPlan) -> bool {
        match plan {
            PhysicalPlan::HashJoin { join_type, .. } if *join_type != JoinType::Inner => true,
            PhysicalPlan::HashJoin { left, right, .. } => {
                has_outer_join(left) || has_outer_join(right)
            }
            _ => plan.children().iter().any(|child| has_outer_join(child)),
        }
    }

    fn find_outer_join(plan: &PhysicalPlan) -> &PhysicalPlan {
        match plan {
            PhysicalPlan::HashJoin { join_type, .. } if *join_type != JoinType::Inner => plan,
            PhysicalPlan::HashJoin { left, right, .. } => {
                if has_outer_join(left) {
                    find_outer_join(left)
                } else {
                    find_outer_join(right)
                }
            }
            other => {
                for child in other.children() {
                    if has_outer_join(child) {
                        return find_outer_join(child);
                    }
                }
                panic!("expected outer join");
            }
        }
    }
}
