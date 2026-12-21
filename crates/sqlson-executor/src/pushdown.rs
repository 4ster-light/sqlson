//! Translation from bound planner expressions to storage pushdown expressions.

use sqlson_planner::{BinaryOp, ScalarExpr, UnaryOp};
use sqlson_types::{DataType, ScanComparison, ScanExpr, ScanOperand, Value};

/// Converts a bound boolean filter into a structured pushdown expression when
/// every node is supported by storage. Returns `None` for residual predicates
/// that must stay in the executor's filter stream.
pub(crate) fn to_scan_expr(expr: &ScalarExpr) -> Option<ScanExpr> {
    match expr {
        ScalarExpr::Literal(value) => match value {
            Value::Boolean(_) | Value::Null => Some(ScanExpr::Literal(value.clone())),
            _ => None,
        },
        ScalarExpr::Column {
            index, data_type, ..
        } if *data_type == DataType::Boolean => Some(ScanExpr::Column(*index)),
        ScalarExpr::Unary {
            op: UnaryOp::Not,
            expr,
        } => Some(ScanExpr::Not {
            expr: Box::new(to_scan_expr(expr)?),
        }),
        ScalarExpr::Binary { op, left, right } => match op {
            BinaryOp::And => Some(ScanExpr::And {
                left: Box::new(to_scan_expr(left)?),
                right: Box::new(to_scan_expr(right)?),
            }),
            BinaryOp::Or => Some(ScanExpr::Or {
                left: Box::new(to_scan_expr(left)?),
                right: Box::new(to_scan_expr(right)?),
            }),
            op if op.is_comparison() => Some(ScanExpr::Compare {
                op: to_comparison(*op)?,
                left: to_operand(left)?,
                right: to_operand(right)?,
            }),
            _ => None,
        },
        ScalarExpr::IsNull { expr, negated } => Some(ScanExpr::IsNull {
            operand: to_operand(expr)?,
            negated: *negated,
        }),
        _ => None,
    }
}

fn to_comparison(op: BinaryOp) -> Option<ScanComparison> {
    match op {
        BinaryOp::Eq => Some(ScanComparison::Eq),
        BinaryOp::NotEq => Some(ScanComparison::NotEq),
        BinaryOp::Lt => Some(ScanComparison::Lt),
        BinaryOp::LtEq => Some(ScanComparison::LtEq),
        BinaryOp::Gt => Some(ScanComparison::Gt),
        BinaryOp::GtEq => Some(ScanComparison::GtEq),
        _ => None,
    }
}

fn to_operand(expr: &ScalarExpr) -> Option<ScanOperand> {
    match expr {
        ScalarExpr::Column { index, .. } => Some(ScanOperand::Column(*index)),
        _ => constant_value(expr).map(ScanOperand::Literal),
    }
}

fn constant_value(expr: &ScalarExpr) -> Option<Value> {
    match expr {
        ScalarExpr::Literal(value) => Some(value.clone()),
        ScalarExpr::Unary {
            op: UnaryOp::Plus,
            expr,
        } => constant_value(expr),
        ScalarExpr::Unary {
            op: UnaryOp::Negate,
            expr,
        } => match constant_value(expr)? {
            Value::Null => Some(Value::Null),
            Value::Int64(value) => value.checked_neg().map(Value::Int64),
            Value::Float64(value) => Some(Value::Float64(-value)),
            Value::Decimal(value) => value.checked_neg().ok().map(Value::Decimal),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn column(index: usize, data_type: DataType) -> ScalarExpr {
        ScalarExpr::Column {
            index,
            data_type,
            name: format!("c{index}"),
        }
    }

    #[test]
    fn translates_comparisons_and_null_tests() {
        let expr = ScalarExpr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(column(0, DataType::Float64)),
            right: Box::new(ScalarExpr::Unary {
                op: UnaryOp::Negate,
                expr: Box::new(ScalarExpr::Literal(Value::Float64(1.5))),
            }),
        };
        assert_eq!(
            to_scan_expr(&expr),
            Some(ScanExpr::Compare {
                op: ScanComparison::Gt,
                left: ScanOperand::Column(0),
                right: ScanOperand::Literal(Value::Float64(-1.5)),
            })
        );

        let null_test = ScalarExpr::IsNull {
            expr: Box::new(column(1, DataType::Utf8)),
            negated: true,
        };
        assert_eq!(
            to_scan_expr(&null_test),
            Some(ScanExpr::IsNull {
                operand: ScanOperand::Column(1),
                negated: true,
            })
        );
    }

    #[test]
    fn translates_decimal_constants_and_preserves_mixed_types() {
        let decimal = sqlson_types::Decimal::parse("1.50").unwrap();
        let expr = ScalarExpr::Binary {
            op: BinaryOp::Lt,
            left: Box::new(column(0, DataType::Decimal)),
            right: Box::new(ScalarExpr::Unary {
                op: UnaryOp::Negate,
                expr: Box::new(ScalarExpr::Literal(Value::Decimal(decimal))),
            }),
        };
        assert_eq!(
            to_scan_expr(&expr),
            Some(ScanExpr::Compare {
                op: ScanComparison::Lt,
                left: ScanOperand::Column(0),
                right: ScanOperand::Literal(Value::Decimal(
                    sqlson_types::Decimal::parse("-1.50").unwrap()
                )),
            })
        );

        let mixed = ScalarExpr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(column(0, DataType::Int64)),
            right: Box::new(ScalarExpr::Literal(Value::Decimal(decimal))),
        };
        assert_eq!(
            to_scan_expr(&mixed),
            Some(ScanExpr::Compare {
                op: ScanComparison::Gt,
                left: ScanOperand::Column(0),
                right: ScanOperand::Literal(Value::Decimal(decimal)),
            })
        );
    }

    #[test]
    fn rejects_unsupported_residual_expressions() {
        let expr = ScalarExpr::Binary {
            op: BinaryOp::Eq,
            left: Box::new(ScalarExpr::Function {
                function: sqlson_planner::ScalarFunction::Lower,
                args: vec![column(0, DataType::Utf8)],
            }),
            right: Box::new(ScalarExpr::Literal(Value::Utf8("north".to_string()))),
        };
        assert!(to_scan_expr(&expr).is_none());

        let arithmetic = ScalarExpr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(ScalarExpr::Binary {
                op: BinaryOp::Add,
                left: Box::new(column(0, DataType::Int64)),
                right: Box::new(ScalarExpr::Literal(Value::Int64(1))),
            }),
            right: Box::new(ScalarExpr::Literal(Value::Int64(2))),
        };
        assert!(to_scan_expr(&arithmetic).is_none());
    }
}
