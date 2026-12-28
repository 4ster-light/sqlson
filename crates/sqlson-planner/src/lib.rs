//! Query planning for sqlson.
//!
//! The pipeline is:
//!
//! 1. [`logical_plan`] turns a parsed [`Select`](sqlson_parser::Select) into a
//!    logical plan with symbolic expressions.
//! 2. [`optimize`] applies predicate pushdown, inner-join order and build-side
//!    selection, and projection pruning.
//! 3. [`physical_plan`] binds expressions to column positions and produces the
//!    operator tree the executor runs.
//!
//! [`plan`] runs all three steps.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod expr;
mod join_order;
mod logical;
mod physical;
mod rules;
mod statement;
#[cfg(test)]
mod test_catalog;

pub use expr::{AggregateFunction, ScalarExpr, ScalarFunction};
pub use logical::{AggregateCall, LogicalExpr, LogicalPlan, OrderKey, ProjectionItem, SortKey};
pub use physical::{AggregateSpec, PhysicalPlan, PhysicalSortKey};
pub use sqlson_parser::{
    BinaryOp, CastTarget, CopyFormat, JoinType, SetOperator, SortDirection, UnaryOp,
};
pub use statement::PlannedStatement;

use sqlson_parser::{Select, Statement};
use sqlson_types::{Catalog, Result};

/// Builds the unoptimized logical plan for a parsed statement.
pub fn logical_plan(select: &Select, catalog: &dyn Catalog) -> Result<LogicalPlan> {
    logical::build(select, catalog)
}

/// Applies logical optimizations: predicate pushdown, inner-join ordering with
/// build-side selection, and projection pruning.
pub fn optimize(plan: LogicalPlan, catalog: &dyn Catalog) -> Result<LogicalPlan> {
    rules::optimize(plan, catalog)
}

/// Binds a logical plan into a physical plan.
pub fn physical_plan(plan: &LogicalPlan, catalog: &dyn Catalog) -> Result<PhysicalPlan> {
    physical::plan_plan(plan, catalog)
}

/// Plans a parsed statement end to end.
pub fn plan(select: &Select, catalog: &dyn Catalog) -> Result<PhysicalPlan> {
    let logical = logical_plan(select, catalog)?;
    let optimized = optimize(logical, catalog)?;
    physical_plan(&optimized, catalog)
}

/// Plans any parsed statement, including write statements.
pub fn plan_statement(statement: &Statement, catalog: &dyn Catalog) -> Result<PlannedStatement> {
    statement::plan_statement(statement, catalog)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use sqlson_parser::{parse_sql, parse_statement};

    fn plans(sql: &str) -> PhysicalPlan {
        let catalog = test_catalog::TestCatalog::sales();
        let select = parse_sql(sql).unwrap();
        plan(&select, &catalog).unwrap()
    }

    fn scans(plan: &PhysicalPlan) -> Vec<&PhysicalPlan> {
        let mut found = Vec::new();
        if matches!(plan, PhysicalPlan::Scan { .. }) {
            found.push(plan);
        }
        for child in plan.children() {
            found.extend(scans(child));
        }
        found
    }

    fn scan_projection(plan: &PhysicalPlan) -> Vec<usize> {
        match plan {
            PhysicalPlan::Scan { projection, .. } => projection.clone(),
            other => panic!("expected scan, found {}", other.node_name()),
        }
    }

    #[test]
    fn prunes_projection_to_used_columns() {
        let plan = plans("SELECT region FROM sales");
        let scan = scans(&plan)[0];
        assert_eq!(scan_projection(scan), vec![0]);
    }

    #[test]
    fn pushes_where_into_the_scan() {
        let plan = plans("SELECT region FROM sales WHERE amount > 10");
        let scan = scans(&plan)[0];
        match scan {
            PhysicalPlan::Scan {
                projection,
                filters,
                ..
            } => {
                assert_eq!(projection, &vec![0, 1]);
                assert_eq!(filters.len(), 1);
            }
            other => panic!("expected scan, found {}", other.node_name()),
        }
    }

    #[test]
    fn keeps_one_column_for_count_star() {
        let plan = plans("SELECT count(*) FROM sales");
        let scan = scans(&plan)[0];
        assert_eq!(scan_projection(scan), vec![0]);
    }

    #[test]
    fn pushes_join_predicates_to_both_sides() {
        let plan = plans(
            "SELECT s.region FROM sales s JOIN regions r ON s.region = r.code \
             WHERE s.amount > 1 AND r.name = 'north'",
        );
        let scans = scans(&plan);
        assert_eq!(scans.len(), 2);
        for scan in scans {
            match scan {
                PhysicalPlan::Scan { filters, .. } => assert_eq!(filters.len(), 1),
                other => panic!("expected scan, found {}", other.node_name()),
            }
        }
    }

    #[test]
    fn keeps_right_side_predicates_above_a_left_join() {
        let plan = plans(
            "SELECT s.region FROM sales s LEFT JOIN regions r ON s.region = r.code \
             WHERE r.name = 'north'",
        );
        let schema = format!("{plan}");
        assert!(schema.contains("Filter"), "{schema}");
        let scans = scans(&plan);
        let right = scans
            .iter()
            .find(|scan| matches!(scan, PhysicalPlan::Scan { table, .. } if table == "regions"))
            .unwrap();
        match right {
            PhysicalPlan::Scan { filters, .. } => assert!(filters.is_empty()),
            other => panic!("expected scan, found {}", other.node_name()),
        }
    }

    #[test]
    fn aggregate_keeps_group_and_argument_columns() {
        let plan = plans("SELECT region, sum(amount) FROM sales GROUP BY region");
        let scan = scans(&plan)[0];
        assert_eq!(scan_projection(scan), vec![0, 1]);
        assert!(format!("{plan}").contains("HashAggregate"));
    }

    #[test]
    fn join_keys_coerce_int_to_decimal() {
        let catalog = test_catalog::TestCatalog::with_prices();
        let select =
            parse_sql("SELECT s.region FROM sales s JOIN prices p ON s.units = p.unit_price")
                .unwrap();
        let plan = plan(&select, &catalog).unwrap();
        let rendered = format!("{plan}");
        assert!(rendered.contains("CAST(units AS decimal)"), "{rendered}");
    }

    #[test]
    fn order_by_ordinal_uses_the_projected_column() {
        let plan = plans("SELECT region FROM sales ORDER BY 1 DESC");
        assert!(format!("{plan}").contains("Sort"));
    }

    #[test]
    fn plans_create_table_as_with_qualified_target_schema() {
        let catalog = test_catalog::TestCatalog::sales();
        let statement = parse_statement(
            "CREATE TABLE totals AS SELECT region, sum(amount) AS total \
             FROM sales GROUP BY region",
        )
        .unwrap();
        let planned = plan_statement(&statement, &catalog).unwrap();
        match planned {
            PlannedStatement::CreateTableAs {
                name,
                target_schema,
                ..
            } => {
                assert_eq!(name, "totals");
                assert_eq!(target_schema.headers(), vec!["region", "total"]);
                assert_eq!(
                    target_schema
                        .field(0)
                        .and_then(|field| field.relation.clone()),
                    Some("totals".to_string())
                );
            }
            other => panic!("unexpected plan {other}"),
        }
    }

    #[test]
    fn plans_insert_with_column_mapping_and_type_errors() {
        let catalog = test_catalog::TestCatalog::sales();
        let statement =
            parse_statement("INSERT INTO sales (amount, region) VALUES (1.5, 'north')").unwrap();
        let planned = plan_statement(&statement, &catalog).unwrap();
        match planned {
            PlannedStatement::InsertValues {
                column_indices,
                target_schema,
                rows,
                ..
            } => {
                assert_eq!(column_indices, vec![1, 0]);
                assert_eq!(target_schema.len(), 3);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].len(), 2);
            }
            other => panic!("unexpected plan {other}"),
        }

        let statement =
            parse_statement("INSERT INTO sales (region) VALUES ('north'), (123)").unwrap();
        assert!(plan_statement(&statement, &catalog).is_ok());

        let statement = parse_statement("INSERT INTO sales (nope) VALUES (1)").unwrap();
        let error = plan_statement(&statement, &catalog).unwrap_err();
        assert!(
            error.to_string().contains("unknown column 'nope'"),
            "{error}"
        );
    }

    #[test]
    fn plans_copy_from_and_copy_to() {
        let catalog = test_catalog::TestCatalog::sales();
        let statement =
            parse_statement("COPY new_table FROM 'input.csv' WITH (DELIMITER ';')").unwrap();
        let planned = plan_statement(&statement, &catalog).unwrap();
        assert!(matches!(
            planned,
            PlannedStatement::CopyFrom {
                ref table,
                delimiter: b';',
                ..
            } if table == "new_table"
        ));

        let statement = parse_statement("COPY sales (region) TO 'out.csv'").unwrap();
        let planned = plan_statement(&statement, &catalog).unwrap();
        match planned {
            PlannedStatement::CopyTo { plan, .. } => {
                assert_eq!(plan.schema().headers(), vec!["region"]);
            }
            other => panic!("unexpected plan {other}"),
        }
    }
}
