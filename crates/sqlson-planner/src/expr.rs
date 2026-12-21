//! Type checking and binding of expressions to column indices.
//!
//! The logical plan keeps expressions in their parsed form. Physical planning
//! binds every expression against the schema of the operator that evaluates it,
//! turning names into positions.

use std::fmt;

use sqlson_parser::{BinaryOp, CastTarget, Expr, Literal, UnaryOp};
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
                DataType::Decimal => Ok(DataType::Decimal),
                other => Err(Error::type_error(format!(
                    "sum expects a numeric argument, found {other}"
                ))),
            },
            Self::Avg => match argument {
                DataType::Int64 | DataType::Float64 | DataType::Null => Ok(DataType::Float64),
                DataType::Decimal => Ok(DataType::Decimal),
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

/// Scalar functions evaluated row by row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarFunction {
    /// Lowercase text.
    Lower,
    /// Uppercase text.
    Upper,
    /// Number of characters in text.
    Length,
    /// Absolute value of a number.
    Abs,
    /// Rounds half away from zero.
    Round,
    /// Largest integer not greater than the value.
    Floor,
    /// Smallest integer not less than the value.
    Ceil,
    /// First non-null argument.
    Coalesce,
}

impl ScalarFunction {
    /// Parses a function name, ignoring ASCII case.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "lower" => Some(Self::Lower),
            "upper" => Some(Self::Upper),
            "length" => Some(Self::Length),
            "abs" => Some(Self::Abs),
            "round" => Some(Self::Round),
            "floor" => Some(Self::Floor),
            "ceil" | "ceiling" => Some(Self::Ceil),
            "coalesce" => Some(Self::Coalesce),
            _ => None,
        }
    }

    /// Canonical lowercase name.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Lower => "lower",
            Self::Upper => "upper",
            Self::Length => "length",
            Self::Abs => "abs",
            Self::Round => "round",
            Self::Floor => "floor",
            Self::Ceil => "ceil",
            Self::Coalesce => "coalesce",
        }
    }

    /// The type produced when the arguments have the given types, also
    /// validating the argument count and kinds.
    pub fn result_type(self, arguments: &[DataType]) -> Result<DataType> {
        let name = self.as_str();
        if !matches!(self, Self::Coalesce) && arguments.len() != 1 {
            return Err(Error::type_error(format!(
                "{name} expects exactly one argument, found {}",
                arguments.len()
            )));
        }
        if matches!(self, Self::Coalesce) && arguments.is_empty() {
            return Err(Error::type_error(
                "coalesce expects at least one argument".to_string(),
            ));
        }
        let argument = arguments.first().copied().unwrap_or(DataType::Null);
        match self {
            Self::Lower | Self::Upper => match argument {
                DataType::Utf8 | DataType::Null => Ok(DataType::Utf8),
                other => Err(Error::type_error(format!(
                    "{name} expects text, found {other}"
                ))),
            },
            Self::Length => match argument {
                DataType::Utf8 | DataType::Null => Ok(DataType::Int64),
                other => Err(Error::type_error(format!(
                    "{name} expects text, found {other}"
                ))),
            },
            Self::Abs | Self::Round | Self::Floor | Self::Ceil => match argument {
                DataType::Int64 => Ok(DataType::Int64),
                DataType::Float64 => Ok(DataType::Float64),
                DataType::Decimal => Ok(DataType::Decimal),
                DataType::Null => Ok(DataType::Null),
                other => Err(Error::type_error(format!(
                    "{name} expects a numeric argument, found {other}"
                ))),
            },
            Self::Coalesce => {
                let mut resolved = DataType::Null;
                for argument in arguments {
                    resolved = DataType::common(resolved, *argument).ok_or_else(|| {
                        Error::type_error(format!(
                            "coalesce arguments have incompatible types {resolved} and {argument}"
                        ))
                    })?;
                }
                Ok(resolved)
            }
        }
    }
}

/// The set of scalar functions available in queries.
#[must_use]
pub fn scalar_function_names() -> &'static str {
    "lower, upper, length, abs, round, floor, ceil, coalesce"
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
    /// Type conversion.
    Cast {
        /// Expression to convert.
        expr: Box<ScalarExpr>,
        /// Requested type.
        target: CastTarget,
    },
    /// Scalar function call.
    Function {
        /// Function to apply.
        function: ScalarFunction,
        /// Bound arguments.
        args: Vec<ScalarExpr>,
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
            Self::Cast { target, .. } => target.data_type(),
            Self::Function { function, args } => function
                .result_type(&args.iter().map(ScalarExpr::data_type).collect::<Vec<_>>())
                .unwrap_or(DataType::Null),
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
            Self::Cast { expr, target } => write!(f, "CAST({expr} AS {target})"),
            Self::Function { function, args } => {
                write!(f, "{}(", function.as_str())?;
                for (index, arg) in args.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{arg}")?;
                }
                f.write_str(")")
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
        Expr::Cast { expr, target } => {
            let inner = bind(expr, schema)?;
            match (inner.data_type(), *target) {
                (
                    DataType::Boolean,
                    CastTarget::Int64 | CastTarget::Float64 | CastTarget::Decimal,
                ) => {
                    return Err(Error::type_error(
                        "cannot cast a boolean to a number; use CAST(... AS utf8) first if the value is text",
                    ));
                }
                (DataType::Int64 | DataType::Float64 | DataType::Decimal, CastTarget::Boolean) => {
                    return Err(Error::type_error(
                        "cannot cast a number to a boolean; compare with 0 instead",
                    ));
                }
                _ => {}
            }
            Ok(ScalarExpr::Cast {
                expr: Box::new(inner),
                target: *target,
            })
        }
        Expr::Function { name, args } => {
            if is_aggregate_name(name) {
                return Err(Error::semantic(format!(
                    "aggregate function '{}' is not allowed in this position",
                    name.to_ascii_lowercase()
                )));
            }
            let Some(function) = ScalarFunction::parse(name) else {
                return Err(Error::unsupported(format!(
                    "function '{}' is not implemented; scalar functions: {}; aggregates: count, sum, avg, min, max",
                    name.to_ascii_lowercase(),
                    scalar_function_names()
                )));
            };
            let mut bound = Vec::with_capacity(args.len());
            for arg in args {
                bound.push(bind(arg, schema)?);
            }
            let types: Vec<DataType> = bound.iter().map(ScalarExpr::data_type).collect();
            function.result_type(&types)?;
            Ok(ScalarExpr::Function {
                function,
                args: bound,
            })
        }
    }
}

fn literal_to_value(literal: &Literal) -> Value {
    match literal {
        Literal::Null => Value::Null,
        Literal::Boolean(value) => Value::Boolean(*value),
        Literal::Int64(value) => Value::Int64(*value),
        Literal::Float64(value) => Value::Float64(*value),
        Literal::Decimal(value) => Value::Decimal(*value),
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
        DataType::Int64 | DataType::Float64 | DataType::Decimal | DataType::Null => Ok(()),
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
            Field::qualified("t", "closed", DataType::Boolean, true),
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

    #[test]
    fn binds_cast_and_scalar_functions() {
        let select = parse_sql("SELECT CAST(amount AS int64), upper(region) FROM t").unwrap();
        let cast = bind(&select.projection[0].expr, &schema()).unwrap();
        assert_eq!(cast.data_type(), DataType::Int64);
        let upper = bind(&select.projection[1].expr, &schema()).unwrap();
        assert_eq!(upper.data_type(), DataType::Utf8);
    }

    #[test]
    fn rejects_text_arguments_to_numeric_functions() {
        let select = parse_sql("SELECT abs(region) FROM t").unwrap();
        let error = bind(&select.projection[0].expr, &schema()).unwrap_err();
        assert!(
            error.to_string().contains("abs expects a numeric argument"),
            "{error}"
        );
    }

    #[test]
    fn coalesce_takes_the_common_type() {
        let select = parse_sql("SELECT coalesce(amount, 0) FROM t").unwrap();
        let bound = bind(&select.projection[0].expr, &schema()).unwrap();
        assert_eq!(bound.data_type(), DataType::Float64);
    }

    #[test]
    fn binds_decimal_expressions_and_aggregates() {
        let schema = Schema::new(vec![
            Field::qualified("t", "price", DataType::Decimal, true),
            Field::qualified("t", "qty", DataType::Int64, true),
            Field::qualified("t", "ratio", DataType::Float64, true),
        ]);
        let select = parse_sql("SELECT price + qty, price * ratio, round(price) FROM t").unwrap();
        let add = bind(&select.projection[0].expr, &schema).unwrap();
        assert_eq!(add.data_type(), DataType::Decimal);
        let mixed = bind(&select.projection[1].expr, &schema).unwrap();
        assert_eq!(mixed.data_type(), DataType::Float64);
        let rounded = bind(&select.projection[2].expr, &schema).unwrap();
        assert_eq!(rounded.data_type(), DataType::Decimal);

        let select = parse_sql("SELECT price FROM t WHERE price > qty AND price > ratio").unwrap();
        let bound = bind(&select.selection.unwrap(), &schema).unwrap();
        assert_eq!(bound.data_type(), DataType::Boolean);

        assert_eq!(
            AggregateFunction::Sum
                .result_type(DataType::Decimal)
                .unwrap(),
            DataType::Decimal
        );
        assert_eq!(
            AggregateFunction::Avg
                .result_type(DataType::Decimal)
                .unwrap(),
            DataType::Decimal
        );
        assert_eq!(
            AggregateFunction::Min
                .result_type(DataType::Decimal)
                .unwrap(),
            DataType::Decimal
        );
        assert_eq!(
            ScalarFunction::Abs
                .result_type(&[DataType::Decimal])
                .unwrap(),
            DataType::Decimal
        );
        assert_eq!(
            ScalarFunction::Floor
                .result_type(&[DataType::Decimal])
                .unwrap(),
            DataType::Decimal
        );
        assert!(comparable(DataType::Decimal, DataType::Int64));
        assert!(comparable(DataType::Decimal, DataType::Float64));
        assert!(!comparable(DataType::Decimal, DataType::Utf8));
    }

    #[test]
    fn rejects_casting_booleans_to_decimal() {
        let schema = Schema::new(vec![Field::qualified("t", "flag", DataType::Boolean, true)]);
        let select = parse_sql("SELECT CAST(flag AS decimal) FROM t").unwrap();
        let error = bind(&select.projection[0].expr, &schema).unwrap_err();
        assert!(
            error.to_string().contains("cannot cast a boolean"),
            "{error}"
        );
        let select = parse_sql("SELECT CAST(1 AS boolean) FROM t").unwrap();
        let error = bind(&select.projection[0].expr, &schema).unwrap_err();
        assert!(
            error.to_string().contains("cannot cast a number"),
            "{error}"
        );
    }

    #[test]
    fn rejects_casting_booleans_to_numbers() {
        let select = parse_sql("SELECT CAST(closed AS int64) FROM t").unwrap();
        let error = bind(&select.projection[0].expr, &schema()).unwrap_err();
        assert!(
            error.to_string().contains("cannot cast a boolean"),
            "{error}"
        );
    }
}
