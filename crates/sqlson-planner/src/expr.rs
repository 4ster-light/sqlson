//! Type checking and binding of expressions to column indices.
//!
//! The logical plan keeps expressions in their parsed form. Physical planning
//! binds every expression against the schema of the operator that evaluates it,
//! turning names into positions.

use std::fmt;

use sqlson_parser::{BinaryOp, Expr, Literal, UnaryOp};
use sqlson_types::{DataType, Error, Result, Schema, Value};

/// Aggregate functions understood by the planner and executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFunction {
    /// Number of non-null arguments, or of rows for `count(*)`.
    Count,
    /// Sum of a numeric argument.
    Sum,
    /// Arithmetic mean of a numeric argument.
    Avg,
    /// Smallest argument value.
    Min,
    /// Largest argument value.
    Max,
}

impl AggregateFunction {
    /// Parses an aggregate name, ignoring ASCII case.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "count" => Some(Self::Count),
            "sum" => Some(Self::Sum),
            "avg" => Some(Self::Avg),
            "min" => Some(Self::Min),
            "max" => Some(Self::Max),
            _ => None,
        }
    }

    /// Canonical lowercase name.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Sum => "sum",
            Self::Avg => "avg",
            Self::Min => "min",
            Self::Max => "max",
        }
    }

    /// The type produced when the argument has type `argument`.
    pub fn result_type(self, argument: DataType) -> Result<DataType> {
        match self {
            Self::Count => Ok(DataType::Int64),
            Self::Sum => match argument {
                DataType::Int64 | DataType::Null => Ok(DataType::Int64),
                DataType::Float64 => Ok(DataType::Float64),
                other => Err(Error::type_error(format!(
                    "sum expects a numeric argument, found {other}"
                ))),
            },
            Self::Avg => match argument {
                DataType::Int64 | DataType::Float64 | DataType::Null => Ok(DataType::Float64),
                other => Err(Error::type_error(format!(
                    "avg expects a numeric argument, found {other}"
                ))),
            },
            Self::Min | Self::Max => Ok(argument),
        }
    }
}

/// True for names that resolve to an aggregate function.
#[must_use]
pub fn is_aggregate_name(name: &str) -> bool {
    AggregateFunction::parse(name).is_some()
}

/// An expression with every column reference resolved to a position.
#[derive(Debug, Clone, PartialEq)]
pub enum ScalarExpr {
    /// A constant value.
    Literal(Value),
    /// A column of the input batch.
    Column {
        /// Position in the input schema.
        index: usize,
        /// Type of the column.
        data_type: DataType,
        /// Column name, kept for plan displays.
        name: String,
    },
    /// Unary operation.
    Unary {
        /// Operator.
        op: UnaryOp,
        /// Operand.
        expr: Box<ScalarExpr>,
    },
    /// Binary operation.
    Binary {
        /// Operator.
        op: BinaryOp,
        /// Left operand.
        left: Box<ScalarExpr>,
        /// Right operand.
        right: Box<ScalarExpr>,
    },
    /// Null test.
    IsNull {
        /// Tested expression.
        expr: Box<ScalarExpr>,
        /// True for `IS NOT NULL`.
        negated: bool,
    },
}

impl ScalarExpr {
    /// The type produced by this expression.
    #[must_use]
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Literal(value) => value.data_type(),
            Self::Column { data_type, .. } => *data_type,
            Self::Unary { op, expr } => match op {
                UnaryOp::Not => DataType::Boolean,
                UnaryOp::Negate | UnaryOp::Plus => expr.data_type(),
            },
            Self::Binary { op, left, right } => {
                if op.is_comparison() || matches!(op, BinaryOp::And | BinaryOp::Or) {
                    DataType::Boolean
                } else {
                    DataType::common(left.data_type(), right.data_type()).unwrap_or(DataType::Null)
                }
            }
            Self::IsNull { .. } => DataType::Boolean,
        }
    }

    /// True when the expression is a constant.
    #[must_use]
    pub fn is_literal(&self) -> bool {
        matches!(self, Self::Literal(_))
    }
}

impl fmt::Display for ScalarExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Literal(value) => write!(f, "{value}"),
            Self::Column { name, .. } => f.write_str(name),
            Self::Unary { op, expr } => write!(f, "{}{expr}", op.as_str()),
            Self::Binary { op, left, right } => {
                write!(f, "({left} {} {right})", op.as_str())
            }
            Self::IsNull { expr, negated } => {
                write!(f, "{expr} IS {}NULL", if *negated { "NOT " } else { "" })
            }
        }
    }
}

/// Binds `expr` against `schema`, converting names into indices and checking
/// that operators receive compatible types.
pub fn bind(expr: &Expr, schema: &Schema) -> Result<ScalarExpr> {
    match expr {
        Expr::Literal(literal) => Ok(ScalarExpr::Literal(literal_to_value(literal))),
        Expr::Column(column) => {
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
        Expr::Wildcard => Err(Error::semantic(
            "'*' is only allowed as a select item or inside count(*)",
        )),
        Expr::Unary { op, expr } => {
            let inner = bind(expr, schema)?;
            match op {
                UnaryOp::Not => require_boolean(&inner, "NOT")?,
                UnaryOp::Negate | UnaryOp::Plus => require_numeric(&inner, "a sign")?,
            }
            Ok(ScalarExpr::Unary {
                op: *op,
                expr: Box::new(inner),
            })
        }
        Expr::Binary { op, left, right } => {
            let left = bind(left, schema)?;
            let right = bind(right, schema)?;
            validate_binary(*op, &left, &right)?;
            Ok(ScalarExpr::Binary {
                op: *op,
                left: Box::new(left),
                right: Box::new(right),
            })
        }
        Expr::IsNull { expr, negated } => Ok(ScalarExpr::IsNull {
            expr: Box::new(bind(expr, schema)?),
            negated: *negated,
        }),
        Expr::Function { name, .. } => {
            if is_aggregate_name(name) {
                Err(Error::semantic(format!(
                    "aggregate function '{}' is not allowed in this position",
                    name.to_ascii_lowercase()
                )))
            } else {
                Err(Error::unsupported(format!(
                    "scalar function '{}' is not implemented; available aggregates are count, sum, avg, min, max",
                    name.to_ascii_lowercase()
                )))
            }
        }
    }
}

fn literal_to_value(literal: &Literal) -> Value {
    match literal {
        Literal::Null => Value::Null,
        Literal::Boolean(value) => Value::Boolean(*value),
        Literal::Int64(value) => Value::Int64(*value),
        Literal::Float64(value) => Value::Float64(*value),
        Literal::Utf8(value) => Value::Utf8(value.clone()),
    }
}

/// Rejects expressions that are neither boolean nor null.
pub(crate) fn require_boolean(expr: &ScalarExpr, context: &str) -> Result<()> {
    match expr.data_type() {
        DataType::Boolean | DataType::Null => Ok(()),
        other => Err(Error::type_error(format!(
            "{context} expects a boolean, found {other}"
        ))),
    }
}

fn require_numeric(expr: &ScalarExpr, context: &str) -> Result<()> {
    match expr.data_type() {
        DataType::Int64 | DataType::Float64 | DataType::Null => Ok(()),
        other => Err(Error::type_error(format!(
            "{context} expects a numeric value, found {other}"
        ))),
    }
}

/// True when two types can be compared or used as join keys.
#[must_use]
pub fn comparable(left: DataType, right: DataType) -> bool {
    left == DataType::Null
        || right == DataType::Null
        || left == right
        || (left.is_numeric() && right.is_numeric())
}

fn validate_binary(op: BinaryOp, left: &ScalarExpr, right: &ScalarExpr) -> Result<()> {
    let left_type = left.data_type();
    let right_type = right.data_type();
    if matches!(op, BinaryOp::And | BinaryOp::Or) {
        require_boolean(left, op.as_str())?;
        require_boolean(right, op.as_str())?;
        return Ok(());
    }
    if op.is_comparison() {
        if comparable(left_type, right_type) {
            return Ok(());
        }
        return Err(Error::type_error(format!(
            "cannot compare {left_type} with {right_type}"
        )));
    }
    require_numeric(left, op.as_str())?;
    require_numeric(right, op.as_str())?;
    if DataType::common(left_type, right_type).is_none() {
        return Err(Error::type_error(format!(
            "arithmetic on {left_type} and {right_type} is not supported"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use sqlson_parser::parse_sql;
    use sqlson_types::{Field, Schema};

    fn schema() -> Schema {
        Schema::new(vec![
            Field::qualified("t", "region", DataType::Utf8, false),
            Field::qualified("t", "amount", DataType::Float64, true),
        ])
    }

    #[test]
    fn binds_columns_and_literals() {
        let select = parse_sql("SELECT region FROM t WHERE amount > 10").unwrap();
        let predicate = select.selection.unwrap();
        let bound = bind(&predicate, &schema()).unwrap();
        assert_eq!(bound.data_type(), DataType::Boolean);
        assert!(format!("{bound}").contains("amount"));
    }

    #[test]
    fn rejects_incompatible_comparisons() {
        let select = parse_sql("SELECT region FROM t WHERE region > 10").unwrap();
        let error = bind(&select.selection.unwrap(), &schema()).unwrap_err();
        assert!(error.to_string().contains("cannot compare"), "{error}");
    }

    #[test]
    fn rejects_non_boolean_filters_after_binding() {
        let select = parse_sql("SELECT region FROM t WHERE amount").unwrap();
        let bound = bind(&select.selection.unwrap(), &schema()).unwrap();
        assert_eq!(bound.data_type(), DataType::Float64);
    }
}
