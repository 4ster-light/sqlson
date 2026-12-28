//! Type checking and binding of expressions to column indices.
//!
//! The logical plan keeps expressions in their parsed form. Physical planning
//! binds every expression against the schema of the operator that evaluates it,
//! turning names into positions.

use std::fmt;

use sqlson_parser::{BinaryOp, CastTarget, ColumnRef, Literal, UnaryOp};
use sqlson_types::{DataType, Error, Result, Schema, Value};

use crate::physical::PhysicalPlan;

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
    /// 1-based substring extraction.
    Substr,
    /// Trims whitespace or specified characters from both ends.
    Trim,
    /// Trims whitespace or specified characters from the start.
    Ltrim,
    /// Trims whitespace or specified characters from the end.
    Rtrim,
    /// Concatenates arguments as text, skipping nulls.
    Concat,
    /// Replaces all occurrences of a substring.
    Replace,
    /// Returns `NULL` when the two arguments compare equal, otherwise the first.
    NullIf,
    /// Truncates a date or timestamp to a calendar/clock unit.
    DateTrunc,
    /// Extracts a numeric field from a date or timestamp.
    Extract,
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
            "substr" | "substring" => Some(Self::Substr),
            "trim" => Some(Self::Trim),
            "ltrim" => Some(Self::Ltrim),
            "rtrim" => Some(Self::Rtrim),
            "concat" => Some(Self::Concat),
            "replace" => Some(Self::Replace),
            "nullif" => Some(Self::NullIf),
            "date_trunc" => Some(Self::DateTrunc),
            "extract" | "date_part" => Some(Self::Extract),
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
            Self::Substr => "substr",
            Self::Trim => "trim",
            Self::Ltrim => "ltrim",
            Self::Rtrim => "rtrim",
            Self::Concat => "concat",
            Self::Replace => "replace",
            Self::NullIf => "nullif",
            Self::DateTrunc => "date_trunc",
            Self::Extract => "extract",
        }
    }

    /// The type produced when the arguments have the given types, also
    /// validating the argument count and kinds.
    pub fn result_type(self, arguments: &[DataType]) -> Result<DataType> {
        let name = self.as_str();
        match self {
            Self::Lower | Self::Upper => {
                require_arity(name, arguments, 1)?;
                require_text_type(arguments[0], name)?;
                Ok(DataType::Utf8)
            }
            Self::Length => {
                require_arity(name, arguments, 1)?;
                require_text_type(arguments[0], name)?;
                Ok(DataType::Int64)
            }
            Self::Abs | Self::Round | Self::Floor | Self::Ceil => {
                require_arity(name, arguments, 1)?;
                match arguments[0] {
                    DataType::Int64 => Ok(DataType::Int64),
                    DataType::Float64 => Ok(DataType::Float64),
                    DataType::Decimal => Ok(DataType::Decimal),
                    DataType::Null => Ok(DataType::Null),
                    other => Err(Error::type_error(format!(
                        "{name} expects a numeric argument, found {other}"
                    ))),
                }
            }
            Self::Coalesce => {
                if arguments.is_empty() {
                    return Err(Error::type_error(
                        "coalesce expects at least one argument".to_string(),
                    ));
                }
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
            Self::Substr => {
                if !matches!(arguments.len(), 2 | 3) {
                    return Err(Error::type_error(format!(
                        "{name} expects 2 or 3 arguments, found {}",
                        arguments.len()
                    )));
                }
                require_text_type(arguments[0], name)?;
                require_int_type(arguments[1], name)?;
                if let Some(len_type) = arguments.get(2) {
                    require_int_type(*len_type, name)?;
                }
                Ok(DataType::Utf8)
            }
            Self::Trim | Self::Ltrim | Self::Rtrim => {
                if !matches!(arguments.len(), 1 | 2) {
                    return Err(Error::type_error(format!(
                        "{name} expects 1 or 2 arguments, found {}",
                        arguments.len()
                    )));
                }
                for argument in arguments {
                    require_text_type(*argument, name)?;
                }
                Ok(DataType::Utf8)
            }
            Self::Concat => {
                if arguments.is_empty() {
                    return Err(Error::type_error(
                        "concat expects at least one argument".to_string(),
                    ));
                }
                Ok(DataType::Utf8)
            }
            Self::Replace => {
                require_arity(name, arguments, 3)?;
                for argument in arguments {
                    require_text_type(*argument, name)?;
                }
                Ok(DataType::Utf8)
            }
            Self::NullIf => {
                require_arity(name, arguments, 2)?;
                if !comparable(arguments[0], arguments[1]) {
                    return Err(Error::type_error(format!(
                        "nullif arguments have incomparable types {} and {}",
                        arguments[0], arguments[1]
                    )));
                }
                Ok(arguments[0])
            }
            Self::DateTrunc => {
                require_arity(name, arguments, 2)?;
                require_text_type(arguments[0], name)?;
                require_temporal_type(arguments[1], name)?;
                Ok(arguments[1])
            }
            Self::Extract => {
                require_arity(name, arguments, 2)?;
                require_text_type(arguments[0], name)?;
                require_temporal_type(arguments[1], name)?;
                Ok(DataType::Int64)
            }
        }
    }
}

fn require_temporal_type(data_type: DataType, context: &str) -> Result<()> {
    match data_type {
        DataType::Date | DataType::Timestamp | DataType::Null => Ok(()),
        other => Err(Error::type_error(format!(
            "{context} expects a date or timestamp argument, found {other}"
        ))),
    }
}

fn require_arity(name: &str, arguments: &[DataType], expected: usize) -> Result<()> {
    if arguments.len() != expected {
        return Err(Error::type_error(format!(
            "{name} expects exactly {expected} argument(s), found {}",
            arguments.len()
        )));
    }
    Ok(())
}

fn require_text_type(data_type: DataType, context: &str) -> Result<()> {
    match data_type {
        DataType::Utf8 | DataType::Null => Ok(()),
        other => Err(Error::type_error(format!(
            "{context} expects text, found {other}"
        ))),
    }
}

fn require_int_type(data_type: DataType, context: &str) -> Result<()> {
    match data_type {
        DataType::Int64 | DataType::Null => Ok(()),
        other => Err(Error::type_error(format!(
            "{context} expects an integer argument, found {other}"
        ))),
    }
}

/// The set of scalar functions available in queries.
#[must_use]
pub fn scalar_function_names() -> &'static str {
    "lower, upper, length, abs, round, floor, ceil, coalesce, substr, trim, ltrim, rtrim, concat, replace, nullif, date_trunc, extract"
}

/// An expression in a logical plan.
///
/// Logical expressions keep column references symbolic (as names) and carry
/// planned subqueries directly. Outer column references are resolved when the
/// expression is lowered inside a subquery: `levels_up` counts query-block
/// boundaries, with `1` meaning the immediate enclosing query scope.
#[derive(Debug, Clone, PartialEq)]
pub enum LogicalExpr {
    /// Literal value.
    Literal(Literal),
    /// Column reference resolved against the current query scope at bind time.
    Column(ColumnRef),
    /// Reference to a column of an enclosing query scope.
    OuterColumn {
        /// Number of query-block boundaries to walk outwards.
        levels_up: usize,
        /// Column reference as written (or canonically qualified).
        column: ColumnRef,
        /// Type of the referenced column.
        data_type: DataType,
    },
    /// `*`, only valid as a projection item or inside `count(*)`.
    Wildcard,
    /// Unary operation.
    Unary {
        /// Operator.
        op: UnaryOp,
        /// Operand.
        expr: Box<LogicalExpr>,
    },
    /// Binary operation.
    Binary {
        /// Operator.
        op: BinaryOp,
        /// Left operand.
        left: Box<LogicalExpr>,
        /// Right operand.
        right: Box<LogicalExpr>,
    },
    /// `expr IS [NOT] NULL`.
    IsNull {
        /// Tested expression.
        expr: Box<LogicalExpr>,
        /// True for `IS NOT NULL`.
        negated: bool,
    },
    /// `CAST(expr AS type)`.
    Cast {
        /// Expression to convert.
        expr: Box<LogicalExpr>,
        /// Requested type.
        target: CastTarget,
    },
    /// Scalar or aggregate function call.
    Function {
        /// Function name as written.
        name: String,
        /// True when `DISTINCT` precedes the arguments (aggregates only).
        distinct: bool,
        /// Arguments, with [`LogicalExpr::Wildcard`] representing `*`.
        args: Vec<LogicalExpr>,
        /// Optional `FILTER (WHERE predicate)` clause (aggregates only).
        filter: Option<Box<LogicalExpr>>,
    },
    /// `CASE [operand] WHEN ... THEN ... [ELSE ...] END`.
    Case {
        /// Optional operand for simple `CASE`.
        operand: Option<Box<LogicalExpr>>,
        /// Ordered `(when, then)` branches.
        when_then: Vec<(LogicalExpr, LogicalExpr)>,
        /// Optional `ELSE` expression.
        else_expr: Option<Box<LogicalExpr>>,
    },
    /// `expr [NOT] LIKE|ILIKE pattern [ESCAPE escape]`.
    Like {
        /// Tested expression.
        expr: Box<LogicalExpr>,
        /// Pattern expression.
        pattern: Box<LogicalExpr>,
        /// Optional single-character escape expression.
        escape: Option<Box<LogicalExpr>>,
        /// True for `NOT LIKE` / `NOT ILIKE`.
        negated: bool,
        /// True for `ILIKE` / `NOT ILIKE`.
        case_insensitive: bool,
    },
    /// `expr [NOT] BETWEEN low AND high`.
    Between {
        /// Tested expression.
        expr: Box<LogicalExpr>,
        /// Lower bound.
        low: Box<LogicalExpr>,
        /// Upper bound.
        high: Box<LogicalExpr>,
        /// True for `NOT BETWEEN`.
        negated: bool,
    },
    /// `expr [NOT] IN (expr, ...)`.
    InList {
        /// Left hand expression.
        expr: Box<LogicalExpr>,
        /// Candidate expressions.
        list: Vec<LogicalExpr>,
        /// True for `NOT IN`.
        negated: bool,
    },
    /// Scalar subquery that must produce exactly one column and at most one row.
    ScalarSubquery {
        /// Planned subquery.
        plan: Box<crate::logical::LogicalPlan>,
        /// Type of the single output column.
        data_type: DataType,
    },
    /// `expr [NOT] IN (SELECT ...)`.
    InSubquery {
        /// Left hand expression evaluated by the enclosing query.
        expr: Box<LogicalExpr>,
        /// Planned subquery, which must produce exactly one column.
        plan: Box<crate::logical::LogicalPlan>,
        /// True for `NOT IN`.
        negated: bool,
        /// Type of the subquery's single output column.
        value_type: DataType,
    },
    /// `EXISTS (SELECT ...)`.
    Exists {
        /// Planned subquery.
        plan: Box<crate::logical::LogicalPlan>,
    },
}

impl LogicalExpr {
    /// Default output column name when no alias is given.
    #[must_use]
    pub fn label(&self) -> String {
        match self {
            Self::Column(column) => column.name.clone(),
            Self::Wildcard => "*".to_string(),
            other => other.to_string(),
        }
    }
}

impl fmt::Display for LogicalExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Literal(literal) => write!(f, "{literal}"),
            Self::Column(column) => write!(f, "{column}"),
            Self::OuterColumn { column, .. } => write!(f, "{column}"),
            Self::Wildcard => f.write_str("*"),
            Self::Unary { op, expr } => write!(f, "{}{expr}", op.as_str()),
            Self::Binary { op, left, right } => {
                write!(f, "({left} {} {right})", op.as_str())
            }
            Self::Cast { expr, target } => write!(f, "CAST({expr} AS {target})"),
            Self::IsNull { expr, negated } => {
                write!(f, "{expr} IS {}NULL", if *negated { "NOT " } else { "" })
            }
            Self::Function {
                name,
                distinct,
                args,
                filter,
            } => {
                write!(f, "{name}(")?;
                if *distinct {
                    f.write_str("DISTINCT ")?;
                }
                for (index, arg) in args.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{arg}")?;
                }
                f.write_str(")")?;
                if let Some(filter) = filter {
                    write!(f, " FILTER (WHERE {filter})")?;
                }
                Ok(())
            }
            Self::Case {
                operand,
                when_then,
                else_expr,
            } => {
                f.write_str("CASE")?;
                if let Some(operand) = operand {
                    write!(f, " {operand}")?;
                }
                for (when, then) in when_then {
                    write!(f, " WHEN {when} THEN {then}")?;
                }
                if let Some(else_expr) = else_expr {
                    write!(f, " ELSE {else_expr}")?;
                }
                f.write_str(" END")
            }
            Self::Like {
                expr,
                pattern,
                escape,
                negated,
                case_insensitive,
            } => {
                let keyword = match (*negated, *case_insensitive) {
                    (false, false) => "LIKE",
                    (true, false) => "NOT LIKE",
                    (false, true) => "ILIKE",
                    (true, true) => "NOT ILIKE",
                };
                write!(f, "({expr} {keyword} {pattern}")?;
                if let Some(escape) = escape {
                    write!(f, " ESCAPE {escape}")?;
                }
                f.write_str(")")
            }
            Self::Between {
                expr,
                low,
                high,
                negated,
            } => write!(
                f,
                "({expr} {}BETWEEN {low} AND {high})",
                if *negated { "NOT " } else { "" }
            ),
            Self::InList {
                expr,
                list,
                negated,
            } => {
                write!(f, "({expr} {}IN (", if *negated { "NOT " } else { "" })?;
                for (index, item) in list.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{item}")?;
                }
                f.write_str("))")
            }
            Self::ScalarSubquery { .. } => f.write_str("(subquery)"),
            Self::InSubquery { expr, negated, .. } => {
                write!(
                    f,
                    "({expr} {}IN (subquery))",
                    if *negated { "NOT " } else { "" }
                )
            }
            Self::Exists { .. } => f.write_str("EXISTS (subquery)"),
        }
    }
}

/// Validates a `CAST` from `data_type` to `target`.
pub(crate) fn validate_cast(data_type: DataType, target: CastTarget) -> Result<()> {
    match (data_type, target) {
        (
            DataType::Boolean,
            CastTarget::Int64
            | CastTarget::Float64
            | CastTarget::Decimal
            | CastTarget::Date
            | CastTarget::Timestamp,
        ) => Err(Error::type_error(
            "cannot cast a boolean to a number or temporal value; use CAST(... AS utf8) first if the value is text",
        )),
        (DataType::Int64 | DataType::Float64 | DataType::Decimal, CastTarget::Boolean) => Err(
            Error::type_error("cannot cast a number to a boolean; compare with 0 instead"),
        ),
        (
            DataType::Int64 | DataType::Float64 | DataType::Decimal,
            CastTarget::Date | CastTarget::Timestamp,
        ) => Err(Error::type_error(format!(
            "cannot cast {data_type} to {target}"
        ))),
        (
            DataType::Date | DataType::Timestamp,
            CastTarget::Boolean | CastTarget::Int64 | CastTarget::Float64 | CastTarget::Decimal,
        ) => Err(Error::type_error(format!(
            "cannot cast {data_type} to {target}"
        ))),
        _ => Ok(()),
    }
}

/// Computes and validates the type of a logical expression against `schema`.
///
/// Outer column references and subqueries already carry their types from
/// lowering; local column references are resolved against `schema`.
pub(crate) fn logical_type(expr: &LogicalExpr, schema: &Schema) -> Result<DataType> {
    match expr {
        LogicalExpr::Literal(literal) => Ok(literal_to_value(literal).data_type()),
        LogicalExpr::Column(column) => {
            let index = schema.index_of(column.relation.as_deref(), &column.name)?;
            let field = schema.field(index).ok_or_else(|| {
                Error::Internal(format!("column index {index} is not in the schema"))
            })?;
            Ok(field.data_type)
        }
        LogicalExpr::OuterColumn { data_type, .. } => Ok(*data_type),
        LogicalExpr::Wildcard => Err(Error::semantic(
            "'*' is only allowed as a select item or inside count(*)",
        )),
        LogicalExpr::Unary { op, expr } => {
            let data_type = logical_type(expr, schema)?;
            match op {
                UnaryOp::Not => require_boolean_type(data_type, "NOT")?,
                UnaryOp::Negate | UnaryOp::Plus => require_numeric_type(data_type, "a sign")?,
            }
            Ok(match op {
                UnaryOp::Not => DataType::Boolean,
                UnaryOp::Negate | UnaryOp::Plus => data_type,
            })
        }
        LogicalExpr::Binary { op, left, right } => {
            let left_type = logical_type(left, schema)?;
            let right_type = logical_type(right, schema)?;
            validate_binary_types(*op, left_type, right_type)?;
            Ok(binary_result_type(*op, left_type, right_type))
        }
        LogicalExpr::IsNull { expr, .. } => {
            logical_type(expr, schema)?;
            Ok(DataType::Boolean)
        }
        LogicalExpr::Cast { expr, target } => {
            let inner = logical_type(expr, schema)?;
            validate_cast(inner, *target)?;
            Ok(target.data_type())
        }
        LogicalExpr::Function {
            name,
            distinct,
            args,
            filter,
        } => {
            if is_aggregate_name(name) {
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
            let Some(function) = ScalarFunction::parse(name) else {
                return Err(Error::unsupported(format!(
                    "function '{}' is not implemented; scalar functions: {}; aggregates: count, sum, avg, min, max",
                    name.to_ascii_lowercase(),
                    scalar_function_names()
                )));
            };
            let mut types = Vec::with_capacity(args.len());
            for arg in args {
                types.push(logical_type(arg, schema)?);
            }
            function.result_type(&types)
        }
        LogicalExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            let operand_type = match operand {
                Some(operand) => Some(logical_type(operand, schema)?),
                None => None,
            };
            let mut branch_types = Vec::with_capacity(when_then.len());
            for (when, then) in when_then {
                branch_types.push((logical_type(when, schema)?, logical_type(then, schema)?));
            }
            let else_type = match else_expr {
                Some(else_expr) => Some(logical_type(else_expr, schema)?),
                None => None,
            };
            validate_case_types(operand_type, &branch_types, else_type)
        }
        LogicalExpr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            require_text_type(logical_type(expr, schema)?, "LIKE")?;
            require_text_type(logical_type(pattern, schema)?, "LIKE pattern")?;
            if let Some(escape) = escape {
                require_text_type(logical_type(escape, schema)?, "LIKE ESCAPE")?;
            }
            Ok(DataType::Boolean)
        }
        LogicalExpr::Between {
            expr, low, high, ..
        } => {
            let value_type = logical_type(expr, schema)?;
            let low_type = logical_type(low, schema)?;
            let high_type = logical_type(high, schema)?;
            validate_between_types(value_type, low_type, high_type)?;
            Ok(DataType::Boolean)
        }
        LogicalExpr::InList { expr, list, .. } => {
            let left_type = logical_type(expr, schema)?;
            let mut item_types = Vec::with_capacity(list.len());
            for item in list {
                item_types.push(logical_type(item, schema)?);
            }
            validate_in_list_types(left_type, &item_types)?;
            Ok(DataType::Boolean)
        }
        LogicalExpr::ScalarSubquery { data_type, .. } => Ok(*data_type),
        LogicalExpr::InSubquery {
            expr, value_type, ..
        } => {
            let left_type = logical_type(expr, schema)?;
            if !comparable(left_type, *value_type) {
                return Err(Error::type_error(format!(
                    "cannot compare {left_type} with {value_type} in IN subquery"
                )));
            }
            Ok(DataType::Boolean)
        }
        LogicalExpr::Exists { .. } => Ok(DataType::Boolean),
    }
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
    /// `CASE [operand] WHEN ... THEN ... [ELSE ...] END`.
    Case {
        /// Optional operand for simple `CASE`.
        operand: Option<Box<ScalarExpr>>,
        /// Ordered `(when, then)` branches.
        when_then: Vec<(ScalarExpr, ScalarExpr)>,
        /// Optional `ELSE` expression.
        else_expr: Option<Box<ScalarExpr>>,
        /// Unified result type across all branches.
        data_type: DataType,
    },
    /// `expr [NOT] LIKE|ILIKE pattern [ESCAPE escape]`.
    Like {
        /// Tested expression.
        expr: Box<ScalarExpr>,
        /// Pattern expression.
        pattern: Box<ScalarExpr>,
        /// Optional single-character escape expression.
        escape: Option<Box<ScalarExpr>>,
        /// True for `NOT LIKE` / `NOT ILIKE`.
        negated: bool,
        /// True for `ILIKE` / `NOT ILIKE`.
        case_insensitive: bool,
    },
    /// `expr [NOT] BETWEEN low AND high`.
    Between {
        /// Tested expression.
        expr: Box<ScalarExpr>,
        /// Lower bound.
        low: Box<ScalarExpr>,
        /// Upper bound.
        high: Box<ScalarExpr>,
        /// True for `NOT BETWEEN`.
        negated: bool,
    },
    /// `expr [NOT] IN (expr, ...)`.
    InList {
        /// Left hand expression.
        expr: Box<ScalarExpr>,
        /// Candidate expressions.
        list: Vec<ScalarExpr>,
        /// True for `NOT IN`.
        negated: bool,
    },
    /// Correlation parameter supplied by the enclosing query.
    Parameter {
        /// Position in the current query's correlation parameter vector.
        index: usize,
        /// Type of the parameter.
        data_type: DataType,
        /// Human readable parameter name for plan displays.
        name: String,
    },
    /// Scalar subquery evaluated per row (or once when uncorrelated).
    ScalarSubquery {
        /// Physical plan of the subquery.
        plan: Box<PhysicalPlan>,
        /// Expressions in the current context producing the subquery's
        /// correlation parameters.
        outer_args: Vec<ScalarExpr>,
        /// Declared type of the subquery output.
        data_type: DataType,
    },
    /// `expr [NOT] IN (subquery)`.
    InSubquery {
        /// Left hand expression.
        expr: Box<ScalarExpr>,
        /// Physical plan of the subquery.
        plan: Box<PhysicalPlan>,
        /// Correlation parameter providers in the current context.
        outer_args: Vec<ScalarExpr>,
        /// True for `NOT IN`.
        negated: bool,
    },
    /// `EXISTS (subquery)`.
    Exists {
        /// Physical plan of the subquery.
        plan: Box<PhysicalPlan>,
        /// Correlation parameter providers in the current context.
        outer_args: Vec<ScalarExpr>,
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
                binary_result_type(*op, left.data_type(), right.data_type())
            }
            Self::IsNull { .. } => DataType::Boolean,
            Self::Cast { target, .. } => target.data_type(),
            Self::Function { function, args } => function
                .result_type(&args.iter().map(ScalarExpr::data_type).collect::<Vec<_>>())
                .unwrap_or(DataType::Null),
            Self::Parameter { data_type, .. }
            | Self::ScalarSubquery { data_type, .. }
            | Self::Case { data_type, .. } => *data_type,
            Self::InSubquery { .. }
            | Self::Exists { .. }
            | Self::Like { .. }
            | Self::Between { .. }
            | Self::InList { .. } => DataType::Boolean,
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
            Self::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                f.write_str("CASE")?;
                if let Some(operand) = operand {
                    write!(f, " {operand}")?;
                }
                for (when, then) in when_then {
                    write!(f, " WHEN {when} THEN {then}")?;
                }
                if let Some(else_expr) = else_expr {
                    write!(f, " ELSE {else_expr}")?;
                }
                f.write_str(" END")
            }
            Self::Like {
                expr,
                pattern,
                escape,
                negated,
                case_insensitive,
            } => {
                let keyword = match (*negated, *case_insensitive) {
                    (false, false) => "LIKE",
                    (true, false) => "NOT LIKE",
                    (false, true) => "ILIKE",
                    (true, true) => "NOT ILIKE",
                };
                write!(f, "({expr} {keyword} {pattern}")?;
                if let Some(escape) = escape {
                    write!(f, " ESCAPE {escape}")?;
                }
                f.write_str(")")
            }
            Self::Between {
                expr,
                low,
                high,
                negated,
            } => write!(
                f,
                "({expr} {}BETWEEN {low} AND {high})",
                if *negated { "NOT " } else { "" }
            ),
            Self::InList {
                expr,
                list,
                negated,
            } => {
                write!(f, "({expr} {}IN (", if *negated { "NOT " } else { "" })?;
                for (index, item) in list.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{item}")?;
                }
                f.write_str("))")
            }
            Self::Parameter { name, index, .. } => write!(f, "param({name}#{index})"),
            Self::ScalarSubquery { .. } => f.write_str("(subquery)"),
            Self::InSubquery { expr, negated, .. } => {
                write!(
                    f,
                    "({expr} {}IN (subquery))",
                    if *negated { "NOT " } else { "" }
                )
            }
            Self::Exists { .. } => f.write_str("EXISTS (subquery)"),
        }
    }
}

pub(crate) fn literal_to_value(literal: &Literal) -> Value {
    match literal {
        Literal::Null => Value::Null,
        Literal::Boolean(value) => Value::Boolean(*value),
        Literal::Int64(value) => Value::Int64(*value),
        Literal::Float64(value) => Value::Float64(*value),
        Literal::Decimal(value) => Value::Decimal(*value),
        Literal::Date(value) => Value::Date(*value),
        Literal::Timestamp(value) => Value::Timestamp(*value),
        Literal::Utf8(value) => Value::Utf8(value.clone()),
    }
}

/// Rejects expressions that are neither boolean nor null.
pub(crate) fn require_boolean_type(data_type: DataType, context: &str) -> Result<()> {
    match data_type {
        DataType::Boolean | DataType::Null => Ok(()),
        other => Err(Error::type_error(format!(
            "{context} expects a boolean, found {other}"
        ))),
    }
}

pub(crate) fn require_numeric_type(data_type: DataType, context: &str) -> Result<()> {
    match data_type {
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
        || (left.is_temporal() && right.is_temporal())
}

/// Strict common type for SQL expressions (`CASE` branches, set operations).
///
/// Unlike [`DataType::common`] (which promotes arbitrary CSV columns to `Utf8`
/// during schema inference), this only widens compatible type families so
/// mixing text with numbers or booleans is rejected at plan time.
pub(crate) fn common_expr_type(left: DataType, right: DataType) -> Option<DataType> {
    match (left, right) {
        (DataType::Null, other) | (other, DataType::Null) => Some(other),
        (a, b) if a == b => Some(a),
        (DataType::Int64, DataType::Decimal) | (DataType::Decimal, DataType::Int64) => {
            Some(DataType::Decimal)
        }
        (DataType::Int64, DataType::Float64)
        | (DataType::Float64, DataType::Int64)
        | (DataType::Decimal, DataType::Float64)
        | (DataType::Float64, DataType::Decimal) => Some(DataType::Float64),
        (DataType::Date, DataType::Timestamp) | (DataType::Timestamp, DataType::Date) => {
            Some(DataType::Timestamp)
        }
        _ => None,
    }
}

pub(crate) fn validate_case_types(
    operand: Option<DataType>,
    when_then: &[(DataType, DataType)],
    else_type: Option<DataType>,
) -> Result<DataType> {
    if when_then.is_empty() {
        return Err(Error::semantic(
            "CASE expression requires at least one WHEN branch".to_string(),
        ));
    }
    let mut resolved = DataType::Null;
    for (when_type, then_type) in when_then {
        match operand {
            Some(operand_type) => {
                if !comparable(operand_type, *when_type) {
                    return Err(Error::type_error(format!(
                        "cannot compare {operand_type} with {when_type} in CASE WHEN"
                    )));
                }
            }
            None => require_boolean_type(*when_type, "CASE WHEN")?,
        }
        resolved = common_expr_type(resolved, *then_type).ok_or_else(|| {
            Error::type_error(format!(
                "CASE branches have incompatible types {resolved} and {then_type}"
            ))
        })?;
    }
    if let Some(else_type) = else_type {
        resolved = common_expr_type(resolved, else_type).ok_or_else(|| {
            Error::type_error(format!(
                "CASE branches have incompatible types {resolved} and {else_type}"
            ))
        })?;
    }
    Ok(resolved)
}

pub(crate) fn validate_between_types(
    value_type: DataType,
    low_type: DataType,
    high_type: DataType,
) -> Result<()> {
    if !comparable(value_type, low_type) {
        return Err(Error::type_error(format!(
            "cannot compare {value_type} with {low_type} in BETWEEN"
        )));
    }
    if !comparable(value_type, high_type) {
        return Err(Error::type_error(format!(
            "cannot compare {value_type} with {high_type} in BETWEEN"
        )));
    }
    Ok(())
}

pub(crate) fn validate_in_list_types(left_type: DataType, item_types: &[DataType]) -> Result<()> {
    if item_types.is_empty() {
        return Err(Error::semantic("IN value list cannot be empty".to_string()));
    }
    for item_type in item_types {
        if !comparable(left_type, *item_type) {
            return Err(Error::type_error(format!(
                "cannot compare {left_type} with {item_type} in IN list"
            )));
        }
    }
    Ok(())
}

pub(crate) fn require_text(data_type: DataType, context: &str) -> Result<()> {
    require_text_type(data_type, context)
}

fn binary_result_type(op: BinaryOp, left: DataType, right: DataType) -> DataType {
    if op.is_comparison() || matches!(op, BinaryOp::And | BinaryOp::Or) {
        return DataType::Boolean;
    }
    match (op, left, right) {
        (BinaryOp::Add, DataType::Date, DataType::Int64 | DataType::Null)
        | (BinaryOp::Add, DataType::Int64 | DataType::Null, DataType::Date)
        | (BinaryOp::Subtract, DataType::Date, DataType::Int64 | DataType::Null) => DataType::Date,
        (BinaryOp::Subtract, DataType::Date, DataType::Date) => DataType::Int64,
        _ => DataType::common(left, right).unwrap_or(DataType::Null),
    }
}

pub(crate) fn validate_binary_types(op: BinaryOp, left: DataType, right: DataType) -> Result<()> {
    if matches!(op, BinaryOp::And | BinaryOp::Or) {
        require_boolean_type(left, op.as_str())?;
        require_boolean_type(right, op.as_str())?;
        return Ok(());
    }
    if op.is_comparison() {
        if comparable(left, right) {
            return Ok(());
        }
        return Err(Error::type_error(format!(
            "cannot compare {left} with {right}"
        )));
    }
    if matches!(
        (op, left, right),
        (
            BinaryOp::Add,
            DataType::Date,
            DataType::Int64 | DataType::Null
        ) | (
            BinaryOp::Add,
            DataType::Int64 | DataType::Null,
            DataType::Date
        ) | (
            BinaryOp::Subtract,
            DataType::Date,
            DataType::Int64 | DataType::Date | DataType::Null
        )
    ) {
        return Ok(());
    }
    if left.is_temporal() || right.is_temporal() {
        return Err(Error::type_error(format!(
            "arithmetic {} on {left} and {right} is not supported",
            op.as_str()
        )));
    }
    require_numeric_type(left, op.as_str())?;
    require_numeric_type(right, op.as_str())?;
    if DataType::common(left, right).is_none() {
        return Err(Error::type_error(format!(
            "arithmetic on {left} and {right} is not supported"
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

    fn lower(expr: &sqlson_parser::Expr) -> LogicalExpr {
        use sqlson_parser::Expr;
        match expr {
            Expr::Literal(literal) => LogicalExpr::Literal(literal.clone()),
            Expr::Column(column) => LogicalExpr::Column(column.clone()),
            Expr::Wildcard => LogicalExpr::Wildcard,
            Expr::Unary { op, expr } => LogicalExpr::Unary {
                op: *op,
                expr: Box::new(lower(expr)),
            },
            Expr::Binary { op, left, right } => LogicalExpr::Binary {
                op: *op,
                left: Box::new(lower(left)),
                right: Box::new(lower(right)),
            },
            Expr::IsNull { expr, negated } => LogicalExpr::IsNull {
                expr: Box::new(lower(expr)),
                negated: *negated,
            },
            Expr::Cast { expr, target } => LogicalExpr::Cast {
                expr: Box::new(lower(expr)),
                target: *target,
            },
            Expr::Function {
                name,
                distinct,
                args,
                filter,
            } => LogicalExpr::Function {
                name: name.clone(),
                distinct: *distinct,
                args: args.iter().map(lower).collect(),
                filter: filter.as_ref().map(|expr| Box::new(lower(expr))),
            },
            other => panic!("unexpected expression in scalar test: {other}"),
        }
    }

    #[test]
    fn binds_columns_and_literals() {
        let select = parse_sql("SELECT region FROM t WHERE amount > 10").unwrap();
        let predicate = select.selection.unwrap();
        let bound = logical_type(&lower(&predicate), &schema()).unwrap();
        assert_eq!(bound, DataType::Boolean);
        assert!(format!("{}", lower(&predicate)).contains("amount"));
    }

    #[test]
    fn rejects_incompatible_comparisons() {
        let select = parse_sql("SELECT region FROM t WHERE region > 10").unwrap();
        let error = logical_type(&lower(&select.selection.unwrap()), &schema()).unwrap_err();
        assert!(error.to_string().contains("cannot compare"), "{error}");
    }

    #[test]
    fn rejects_non_boolean_filters_after_binding() {
        let select = parse_sql("SELECT region FROM t WHERE amount").unwrap();
        let bound = logical_type(&lower(&select.selection.unwrap()), &schema()).unwrap();
        assert_eq!(bound, DataType::Float64);
    }

    #[test]
    fn binds_cast_and_scalar_functions() {
        let select = parse_sql("SELECT CAST(amount AS int64), upper(region) FROM t").unwrap();
        let cast = logical_type(&lower(&select.projection[0].expr), &schema()).unwrap();
        assert_eq!(cast, DataType::Int64);
        let upper = logical_type(&lower(&select.projection[1].expr), &schema()).unwrap();
        assert_eq!(upper, DataType::Utf8);
    }

    #[test]
    fn rejects_text_arguments_to_numeric_functions() {
        let select = parse_sql("SELECT abs(region) FROM t").unwrap();
        let error = logical_type(&lower(&select.projection[0].expr), &schema()).unwrap_err();
        assert!(
            error.to_string().contains("abs expects a numeric argument"),
            "{error}"
        );
    }

    #[test]
    fn coalesce_takes_the_common_type() {
        let select = parse_sql("SELECT coalesce(amount, 0) FROM t").unwrap();
        let bound = logical_type(&lower(&select.projection[0].expr), &schema()).unwrap();
        assert_eq!(bound, DataType::Float64);
    }

    #[test]
    fn binds_decimal_expressions_and_aggregates() {
        let schema = Schema::new(vec![
            Field::qualified("t", "price", DataType::Decimal, true),
            Field::qualified("t", "qty", DataType::Int64, true),
            Field::qualified("t", "ratio", DataType::Float64, true),
        ]);
        let select = parse_sql("SELECT price + qty, price * ratio, round(price) FROM t").unwrap();
        let add = logical_type(&lower(&select.projection[0].expr), &schema).unwrap();
        assert_eq!(add, DataType::Decimal);
        let mixed = logical_type(&lower(&select.projection[1].expr), &schema).unwrap();
        assert_eq!(mixed, DataType::Float64);
        let rounded = logical_type(&lower(&select.projection[2].expr), &schema).unwrap();
        assert_eq!(rounded, DataType::Decimal);

        let select = parse_sql("SELECT price FROM t WHERE price > qty AND price > ratio").unwrap();
        let bound = logical_type(&lower(&select.selection.unwrap()), &schema).unwrap();
        assert_eq!(bound, DataType::Boolean);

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
        let error = logical_type(&lower(&select.projection[0].expr), &schema).unwrap_err();
        assert!(
            error.to_string().contains("cannot cast a boolean"),
            "{error}"
        );
        let select = parse_sql("SELECT CAST(1 AS boolean) FROM t").unwrap();
        let error = logical_type(&lower(&select.projection[0].expr), &schema).unwrap_err();
        assert!(
            error.to_string().contains("cannot cast a number"),
            "{error}"
        );
    }

    #[test]
    fn rejects_casting_booleans_to_numbers() {
        let select = parse_sql("SELECT CAST(closed AS int64) FROM t").unwrap();
        let error = logical_type(&lower(&select.projection[0].expr), &schema()).unwrap_err();
        assert!(
            error.to_string().contains("cannot cast a boolean"),
            "{error}"
        );
    }
}
