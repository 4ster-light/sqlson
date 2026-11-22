//! Vectorized expression evaluation over columnar batches.

use std::cmp::Ordering;

use sqlson_planner::{BinaryOp, CastTarget, ScalarExpr, ScalarFunction, UnaryOp};
use sqlson_types::{Array, ArrayBuilder, Batch, DataType, Error, Result, Value};

/// Evaluates `expr` against `batch`, producing one array with the same number
/// of rows as the batch.
pub(crate) fn evaluate(expr: &ScalarExpr, batch: &Batch) -> Result<Array> {
    match expr {
        ScalarExpr::Literal(value) => Ok(constant_array(value, batch.num_rows())),
        ScalarExpr::Column { index, .. } => Ok(batch.column(*index)?.clone()),
        ScalarExpr::Unary { op, expr } => {
            let input = evaluate(expr, batch)?;
            unary(*op, &input)
        }
        ScalarExpr::Binary { op, left, right } => {
            let left = evaluate(left, batch)?;
            let right = evaluate(right, batch)?;
            binary(*op, &left, &right)
        }
        ScalarExpr::IsNull { expr, negated } => {
            let input = evaluate(expr, batch)?;
            let mut values = Vec::with_capacity(input.len());
            for row in 0..input.len() {
                values.push(Some(input.is_null(row) != *negated));
            }
            Ok(Array::Boolean(values))
        }
        ScalarExpr::Cast { expr, target } => {
            let input = evaluate(expr, batch)?;
            cast_array(&input, *target)
        }
        ScalarExpr::Function { function, args } => {
            let mut columns = Vec::with_capacity(args.len());
            for arg in args {
                columns.push(evaluate(arg, batch)?);
            }
            call_function(*function, &columns)
        }
    }
}

/// Casts every value of `array` to `target`.
fn cast_array(array: &Array, target: CastTarget) -> Result<Array> {
    let rows = array.len();
    let mut values = Vec::with_capacity(rows);
    for row in 0..rows {
        let value = array.value(row).unwrap_or(Value::Null);
        values.push(cast_value(&value, target)?);
    }
    Array::from_values(values)
}

fn cast_value(value: &Value, target: CastTarget) -> Result<Value> {
    match (value, target) {
        (Value::Null, _) => Ok(Value::Null),
        (Value::Boolean(inner), CastTarget::Boolean) => Ok(Value::Boolean(*inner)),
        (Value::Boolean(inner), CastTarget::Utf8) => Ok(Value::Utf8(inner.to_string())),
        (Value::Boolean(_), _) => Err(Error::type_error(
            "cannot cast a boolean to a number".to_string(),
        )),
        (Value::Int64(inner), CastTarget::Int64) => Ok(Value::Int64(*inner)),
        (Value::Int64(inner), CastTarget::Float64) => Ok(Value::Float64(*inner as f64)),
        (Value::Int64(inner), CastTarget::Utf8) => Ok(Value::Utf8(inner.to_string())),
        (Value::Int64(_), CastTarget::Boolean) => Err(Error::type_error(
            "cannot cast a number to a boolean".to_string(),
        )),
        (Value::Float64(inner), CastTarget::Float64) => Ok(Value::Float64(*inner)),
        (Value::Float64(inner), CastTarget::Int64) => {
            let truncated = inner.trunc();
            // Exactly -2^63 stays valid because it is i64::MIN; anything
            // beyond the i64 range on either side is rejected.
            let limit = 2f64.powi(63);
            if truncated.is_nan() || truncated >= limit || truncated < -limit {
                return Err(Error::type_error(
                    "float value is out of range for int64".to_string(),
                ));
            }
            Ok(Value::Int64(truncated as i64))
        }
        (Value::Float64(inner), CastTarget::Utf8) => Ok(Value::Utf8(inner.to_string())),
        (Value::Float64(_), CastTarget::Boolean) => Err(Error::type_error(
            "cannot cast a number to a boolean".to_string(),
        )),
        (Value::Utf8(text), CastTarget::Utf8) => Ok(Value::Utf8(text.clone())),
        (Value::Utf8(text), other) => Value::parse_scalar(text, other.data_type()),
    }
}

/// Applies a scalar function to whole columns.
fn call_function(function: ScalarFunction, columns: &[Array]) -> Result<Array> {
    let rows = columns.first().map_or(0, Array::len);
    match function {
        ScalarFunction::Lower => text_map(columns, str::to_lowercase),
        ScalarFunction::Upper => text_map(columns, str::to_uppercase),
        ScalarFunction::Length => text_length(columns),
        ScalarFunction::Abs => numeric_abs(columns),
        ScalarFunction::Round => numeric_transform(columns, f64::round),
        ScalarFunction::Floor => numeric_transform(columns, f64::floor),
        ScalarFunction::Ceil => numeric_transform(columns, f64::ceil),
        ScalarFunction::Coalesce => {
            // Build the array with the declared result type instead of
            // inferring it from the first non-null value, so an integer
            // argument widened to a float column keeps its declared type.
            let data_type =
                function.result_type(&columns.iter().map(Array::data_type).collect::<Vec<_>>())?;
            let mut builder = ArrayBuilder::new(data_type);
            for row in 0..rows {
                let mut picked = Value::Null;
                for column in columns {
                    if let Some(value) = column.value(row) {
                        if !value.is_null() {
                            picked = value;
                            break;
                        }
                    }
                }
                builder.push(&picked)?;
            }
            Ok(builder.finish())
        }
    }
}

fn text_map(columns: &[Array], transform: fn(&str) -> String) -> Result<Array> {
    let column = columns
        .first()
        .ok_or_else(|| Error::Internal("text function is missing its argument".to_string()))?;
    match column {
        Array::Utf8(values) => Ok(Array::Utf8(
            values
                .iter()
                .map(|value| value.as_deref().map(transform))
                .collect(),
        )),
        Array::Null(rows) => Ok(Array::Utf8(vec![None; *rows])),
        other => Err(Error::type_error(format!(
            "expected text, found {}",
            other.data_type()
        ))),
    }
}

fn text_length(columns: &[Array]) -> Result<Array> {
    let column = columns
        .first()
        .ok_or_else(|| Error::Internal("length is missing its argument".to_string()))?;
    match column {
        Array::Utf8(values) => Ok(Array::Int64(
            values
                .iter()
                .map(|value| value.as_ref().map(|text| text.chars().count() as i64))
                .collect(),
        )),
        Array::Null(rows) => Ok(Array::Int64(vec![None; *rows])),
        other => Err(Error::type_error(format!(
            "expected text, found {}",
            other.data_type()
        ))),
    }
}

fn numeric_abs(columns: &[Array]) -> Result<Array> {
    let column = columns
        .first()
        .ok_or_else(|| Error::Internal("abs is missing its argument".to_string()))?;
    match column {
        Array::Int64(values) => {
            let mut output = Vec::with_capacity(values.len());
            for value in values {
                match value {
                    Some(value) => output.push(Some(
                        value
                            .checked_abs()
                            .ok_or_else(|| Error::type_error("integer overflow in abs"))?,
                    )),
                    None => output.push(None),
                }
            }
            Ok(Array::Int64(output))
        }
        Array::Float64(values) => Ok(Array::Float64(
            values.iter().map(|value| value.map(f64::abs)).collect(),
        )),
        Array::Null(rows) => Ok(Array::Null(*rows)),
        other => Err(Error::type_error(format!(
            "expected a numeric value, found {}",
            other.data_type()
        ))),
    }
}

fn numeric_transform(columns: &[Array], transform: fn(f64) -> f64) -> Result<Array> {
    let column = columns
        .first()
        .ok_or_else(|| Error::Internal("numeric function is missing its argument".to_string()))?;
    match column {
        Array::Int64(values) => Ok(Array::Int64(values.clone())),
        Array::Float64(values) => Ok(Array::Float64(
            values.iter().map(|value| value.map(transform)).collect(),
        )),
        Array::Null(rows) => Ok(Array::Null(*rows)),
        other => Err(Error::type_error(format!(
            "expected a numeric value, found {}",
            other.data_type()
        ))),
    }
}

/// An array holding one constant value repeated `rows` times.
pub(crate) fn constant_array(value: &Value, rows: usize) -> Array {
    match value {
        Value::Null => Array::Null(rows),
        Value::Boolean(value) => Array::Boolean(vec![Some(*value); rows]),
        Value::Int64(value) => Array::Int64(vec![Some(*value); rows]),
        Value::Float64(value) => Array::Float64(vec![Some(*value); rows]),
        Value::Utf8(value) => Array::Utf8(vec![Some(value.clone()); rows]),
    }
}

fn unary(op: UnaryOp, input: &Array) -> Result<Array> {
    match op {
        UnaryOp::Not => Ok(Array::Boolean(
            to_bools(input)?
                .into_iter()
                .map(|value| value.map(|value| !value))
                .collect(),
        )),
        UnaryOp::Plus => Ok(input.clone()),
        UnaryOp::Negate => match input {
            Array::Int64(values) => {
                let mut output = Vec::with_capacity(values.len());
                for value in values {
                    match value {
                        Some(value) => output.push(Some(value.checked_neg().ok_or_else(|| {
                            Error::type_error("integer overflow while negating a value")
                        })?)),
                        None => output.push(None),
                    }
                }
                Ok(Array::Int64(output))
            }
            Array::Float64(values) => Ok(Array::Float64(
                values
                    .iter()
                    .map(|value| value.map(|value| -value))
                    .collect(),
            )),
            Array::Null(rows) => Ok(Array::Null(*rows)),
            other => Err(Error::type_error(format!(
                "cannot negate a {} value",
                other.data_type()
            ))),
        },
    }
}

fn binary(op: BinaryOp, left: &Array, right: &Array) -> Result<Array> {
    match op {
        BinaryOp::And => boolean_logic(left, right, false),
        BinaryOp::Or => boolean_logic(left, right, true),
        op if op.is_comparison() => compare(left, right, op),
        _ => arithmetic(op, left, right),
    }
}

fn to_bools(array: &Array) -> Result<Vec<Option<bool>>> {
    match array {
        Array::Boolean(values) => Ok(values.clone()),
        Array::Null(rows) => Ok(vec![None; *rows]),
        other => Err(Error::type_error(format!(
            "expected a boolean, found {}",
            other.data_type()
        ))),
    }
}

fn boolean_logic(left: &Array, right: &Array, is_or: bool) -> Result<Array> {
    let left = to_bools(left)?;
    let right = to_bools(right)?;
    if left.len() != right.len() {
        return Err(Error::Internal(
            "boolean operands have different lengths".to_string(),
        ));
    }
    let mut output = Vec::with_capacity(left.len());
    for (left, right) in left.iter().zip(&right) {
        output.push(match (left, right) {
            (Some(true), _) | (_, Some(true)) if is_or => Some(true),
            (Some(false), _) | (_, Some(false)) if !is_or => Some(false),
            (Some(_), Some(_)) => Some(!is_or),
            _ => None,
        });
    }
    Ok(Array::Boolean(output))
}

fn compare(left: &Array, right: &Array, op: BinaryOp) -> Result<Array> {
    let rows = left.len().max(right.len());
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        let ordering = cell_order(left, right, row)?;
        output.push(ordering.map(|ordering| match op {
            BinaryOp::Eq => ordering == Ordering::Equal,
            BinaryOp::NotEq => ordering != Ordering::Equal,
            BinaryOp::Lt => ordering == Ordering::Less,
            BinaryOp::LtEq => ordering != Ordering::Greater,
            BinaryOp::Gt => ordering == Ordering::Greater,
            BinaryOp::GtEq => ordering != Ordering::Less,
            _ => false,
        }));
    }
    Ok(Array::Boolean(output))
}

fn cell_order(left: &Array, right: &Array, row: usize) -> Result<Option<Ordering>> {
    match (left, right) {
        (Array::Null(_), _) | (_, Array::Null(_)) => Ok(None),
        (Array::Int64(left), Array::Int64(right)) => Ok(compare_optional(
            left.get(row).copied().flatten(),
            right.get(row).copied().flatten(),
        )),
        (Array::Float64(left), Array::Float64(right)) => Ok(compare_optional(
            left.get(row).copied().flatten(),
            right.get(row).copied().flatten(),
        )),
        (Array::Int64(left), Array::Float64(right)) => Ok(compare_optional(
            left.get(row).copied().flatten().map(|value| value as f64),
            right.get(row).copied().flatten(),
        )),
        (Array::Float64(left), Array::Int64(right)) => Ok(compare_optional(
            left.get(row).copied().flatten(),
            right.get(row).copied().flatten().map(|value| value as f64),
        )),
        (Array::Utf8(left), Array::Utf8(right)) => Ok(compare_optional(
            left.get(row).and_then(|value| value.as_deref()),
            right.get(row).and_then(|value| value.as_deref()),
        )),
        (Array::Boolean(left), Array::Boolean(right)) => Ok(compare_optional(
            left.get(row).copied().flatten(),
            right.get(row).copied().flatten(),
        )),
        (left, right) => Err(Error::type_error(format!(
            "cannot compare {} with {}",
            left.data_type(),
            right.data_type()
        ))),
    }
}

fn compare_optional<T: PartialOrd>(left: Option<T>, right: Option<T>) -> Option<Ordering> {
    match (left, right) {
        (Some(left), Some(right)) => left.partial_cmp(&right),
        _ => None,
    }
}

fn arithmetic(op: BinaryOp, left: &Array, right: &Array) -> Result<Array> {
    let result_type =
        DataType::common(left.data_type(), right.data_type()).unwrap_or(DataType::Null);
    match result_type {
        DataType::Int64 => {
            let left = to_int64(left)?;
            let right = to_int64(right)?;
            let mut output = Vec::with_capacity(left.len());
            for (left, right) in left.iter().zip(&right) {
                output.push(match (left, right) {
                    (Some(left), Some(right)) => Some(int_operation(op, *left, *right)?),
                    _ => None,
                });
            }
            Ok(Array::Int64(output))
        }
        DataType::Float64 => {
            let left = to_float64(left)?;
            let right = to_float64(right)?;
            let mut output = Vec::with_capacity(left.len());
            for (left, right) in left.iter().zip(&right) {
                output.push(match (left, right) {
                    (Some(left), Some(right)) => Some(float_operation(op, *left, *right)?),
                    _ => None,
                });
            }
            Ok(Array::Float64(output))
        }
        _ => Ok(Array::Null(left.len().max(right.len()))),
    }
}

fn int_operation(op: BinaryOp, left: i64, right: i64) -> Result<i64> {
    let overflow = || Error::type_error(format!("integer overflow in {}", op.as_str()));
    match op {
        BinaryOp::Add => left.checked_add(right).ok_or_else(overflow),
        BinaryOp::Subtract => left.checked_sub(right).ok_or_else(overflow),
        BinaryOp::Multiply => left.checked_mul(right).ok_or_else(overflow),
        BinaryOp::Divide => {
            if right == 0 {
                return Err(Error::type_error("division by zero"));
            }
            left.checked_div(right).ok_or_else(overflow)
        }
        BinaryOp::Modulo => {
            if right == 0 {
                return Err(Error::type_error("division by zero"));
            }
            left.checked_rem(right).ok_or_else(overflow)
        }
        other => Err(Error::Internal(format!(
            "{} is not an arithmetic operator",
            other.as_str()
        ))),
    }
}

fn float_operation(op: BinaryOp, left: f64, right: f64) -> Result<f64> {
    match op {
        BinaryOp::Add => Ok(left + right),
        BinaryOp::Subtract => Ok(left - right),
        BinaryOp::Multiply => Ok(left * right),
        BinaryOp::Divide => {
            if right == 0.0 {
                return Err(Error::type_error("division by zero"));
            }
            Ok(left / right)
        }
        BinaryOp::Modulo => {
            if right == 0.0 {
                return Err(Error::type_error("division by zero"));
            }
            Ok(left % right)
        }
        other => Err(Error::Internal(format!(
            "{} is not an arithmetic operator",
            other.as_str()
        ))),
    }
}

fn to_int64(array: &Array) -> Result<Vec<Option<i64>>> {
    match array {
        Array::Int64(values) => Ok(values.clone()),
        Array::Null(rows) => Ok(vec![None; *rows]),
        other => Err(Error::type_error(format!(
            "expected an int64 value, found {}",
            other.data_type()
        ))),
    }
}

fn to_float64(array: &Array) -> Result<Vec<Option<f64>>> {
    match array {
        Array::Float64(values) => Ok(values.clone()),
        Array::Int64(values) => Ok(values
            .iter()
            .map(|value| value.map(|value| value as f64))
            .collect()),
        Array::Null(rows) => Ok(vec![None; *rows]),
        other => Err(Error::type_error(format!(
            "expected a numeric value, found {}",
            other.data_type()
        ))),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use std::sync::Arc;

    use sqlson_types::{Field, Schema};

    fn batch() -> Batch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Float64, true),
        ]));
        Batch::try_new(
            schema,
            vec![
                Array::Int64(vec![Some(1), Some(2), None]),
                Array::Float64(vec![Some(1.5), None, Some(3.0)]),
            ],
        )
        .unwrap()
    }

    fn column(index: usize) -> ScalarExpr {
        let data_type = if index == 0 {
            DataType::Int64
        } else {
            DataType::Float64
        };
        ScalarExpr::Column {
            index,
            data_type,
            name: "c".to_string(),
        }
    }

    #[test]
    fn evaluates_arithmetic_with_null_propagation() {
        let batch = batch();
        let expr = ScalarExpr::Binary {
            op: BinaryOp::Add,
            left: Box::new(column(0)),
            right: Box::new(ScalarExpr::Literal(Value::Float64(0.5))),
        };
        let array = evaluate(&expr, &batch).unwrap();
        assert_eq!(array, Array::Float64(vec![Some(1.5), Some(2.5), None]));
    }

    #[test]
    fn comparisons_produce_nulls_for_nulls() {
        let batch = batch();
        let expr = ScalarExpr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(column(0)),
            right: Box::new(ScalarExpr::Literal(Value::Int64(1))),
        };
        let array = evaluate(&expr, &batch).unwrap();
        assert_eq!(array, Array::Boolean(vec![Some(false), Some(true), None]));
    }

    #[test]
    fn boolean_logic_is_three_valued() {
        let batch = batch();
        let expr = ScalarExpr::Binary {
            op: BinaryOp::And,
            left: Box::new(ScalarExpr::Binary {
                op: BinaryOp::Gt,
                left: Box::new(column(0)),
                right: Box::new(ScalarExpr::Literal(Value::Int64(0))),
            }),
            right: Box::new(ScalarExpr::Literal(Value::Boolean(true))),
        };
        let array = evaluate(&expr, &batch).unwrap();
        assert_eq!(array, Array::Boolean(vec![Some(true), Some(true), None]));
    }

    #[test]
    fn rejects_division_by_zero() {
        let batch = batch();
        let expr = ScalarExpr::Binary {
            op: BinaryOp::Divide,
            left: Box::new(column(0)),
            right: Box::new(ScalarExpr::Literal(Value::Int64(0))),
        };
        let error = evaluate(&expr, &batch).unwrap_err();
        assert!(error.to_string().contains("division by zero"), "{error}");
    }

    #[test]
    fn casts_text_and_numbers() {
        let batch = batch();
        let text = ScalarExpr::Cast {
            expr: Box::new(column(0)),
            target: CastTarget::Utf8,
        };
        assert_eq!(
            evaluate(&text, &batch).unwrap(),
            Array::Utf8(vec![Some("1".to_string()), Some("2".to_string()), None])
        );
        let truncated = ScalarExpr::Cast {
            expr: Box::new(column(1)),
            target: CastTarget::Int64,
        };
        assert_eq!(
            evaluate(&truncated, &batch).unwrap(),
            Array::Int64(vec![Some(1), None, Some(3)])
        );
    }

    #[test]
    fn applies_scalar_functions() {
        let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, true)]));
        let batch = Batch::try_new(
            schema,
            vec![Array::Utf8(vec![
                Some("North".to_string()),
                None,
                Some("west".to_string()),
            ])],
        )
        .unwrap();
        let name = ScalarExpr::Column {
            index: 0,
            data_type: DataType::Utf8,
            name: "name".to_string(),
        };
        let upper = ScalarExpr::Function {
            function: ScalarFunction::Upper,
            args: vec![name.clone()],
        };
        assert_eq!(
            evaluate(&upper, &batch).unwrap(),
            Array::Utf8(vec![
                Some("NORTH".to_string()),
                None,
                Some("WEST".to_string())
            ])
        );
        let length = ScalarExpr::Function {
            function: ScalarFunction::Length,
            args: vec![name],
        };
        assert_eq!(
            evaluate(&length, &batch).unwrap(),
            Array::Int64(vec![Some(5), None, Some(4)])
        );
    }

    #[test]
    fn coalesce_picks_the_first_non_null() {
        let batch = batch();
        let expr = ScalarExpr::Function {
            function: ScalarFunction::Coalesce,
            args: vec![
                ScalarExpr::Literal(Value::Null),
                ScalarExpr::Literal(Value::Int64(7)),
            ],
        };
        assert_eq!(
            evaluate(&expr, &batch).unwrap(),
            Array::Int64(vec![Some(7), Some(7), Some(7)])
        );
    }

    #[test]
    fn is_null_handles_all_null_columns() {
        let batch = batch();
        let expr = ScalarExpr::IsNull {
            expr: Box::new(column(0)),
            negated: true,
        };
        let array = evaluate(&expr, &batch).unwrap();
        assert_eq!(
            array,
            Array::Boolean(vec![Some(true), Some(true), Some(false)])
        );
    }
}
