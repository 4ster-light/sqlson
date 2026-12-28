//! Vectorized expression evaluation over columnar batches.

use std::cmp::Ordering;
use std::sync::Arc;

use sqlson_planner::{BinaryOp, CastTarget, ScalarExpr, ScalarFunction, UnaryOp};
use sqlson_types::{
    Array, ArrayBuilder, Batch, DataType, Decimal, Error, Result, SelectionVector, Value, ValueRef,
    compare_values, int64_to_float64,
};

use crate::EvalContext;

/// Evaluates `expr` against `batch`, producing one array with the same number
/// of rows as the batch.
pub(crate) fn evaluate(expr: &ScalarExpr, batch: &Batch, ctx: &EvalContext) -> Result<Array> {
    evaluate_rows(expr, batch, ctx, None)
}

/// Evaluates `expr` only for the selected rows of `batch`.
///
/// Columns are gathered through the selection vector only when an expression
/// actually references them, which is the late-materialization path used by
/// filtered projections: rows rejected by a predicate never gather payload
/// columns.
pub(crate) fn evaluate_selected(
    expr: &ScalarExpr,
    batch: &Batch,
    selection: &SelectionVector,
    ctx: &EvalContext,
) -> Result<Array> {
    evaluate_rows(expr, batch, ctx, Some(selection))
}

fn evaluate_rows(
    expr: &ScalarExpr,
    batch: &Batch,
    ctx: &EvalContext,
    selection: Option<&SelectionVector>,
) -> Result<Array> {
    let rows = selection.map_or(batch.num_rows(), SelectionVector::len);
    match expr {
        ScalarExpr::Literal(value) => Ok(constant_array(value, rows)),
        ScalarExpr::Column { index, .. } => {
            let column = batch.column(*index)?;
            Ok(match selection {
                Some(selection) => column.take(selection.as_slice()),
                None => column.clone(),
            })
        }
        ScalarExpr::Parameter {
            index, data_type, ..
        } => {
            let value = ctx.params.get(*index).cloned().ok_or_else(|| {
                Error::Internal(format!(
                    "correlation parameter {index} is missing from the execution context"
                ))
            })?;
            array_from_value(&value, *data_type, rows)
        }
        ScalarExpr::Unary { op, expr } => {
            let input = evaluate_rows(expr, batch, ctx, selection)?;
            unary(*op, &input)
        }
        ScalarExpr::Binary { op, left, right } => {
            let left = evaluate_rows(left, batch, ctx, selection)?;
            let right = evaluate_rows(right, batch, ctx, selection)?;
            binary(*op, &left, &right)
        }
        ScalarExpr::IsNull { expr, negated } => {
            let input = evaluate_rows(expr, batch, ctx, selection)?;
            let mut values = Vec::with_capacity(input.len());
            for row in 0..input.len() {
                values.push(Some(input.is_null(row) != *negated));
            }
            Ok(Array::Boolean(values))
        }
        ScalarExpr::Cast { expr, target } => {
            let input = evaluate_rows(expr, batch, ctx, selection)?;
            cast_array(&input, *target)
        }
        ScalarExpr::Function { function, args } => {
            let mut columns = Vec::with_capacity(args.len());
            for arg in args {
                columns.push(evaluate_rows(arg, batch, ctx, selection)?);
            }
            call_function(*function, &columns)
        }
        ScalarExpr::Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } => evaluate_case(
            operand.as_deref(),
            when_then,
            else_expr.as_deref(),
            *data_type,
            batch,
            ctx,
            selection,
        ),
        ScalarExpr::Like {
            expr,
            pattern,
            escape,
            negated,
            case_insensitive,
        } => evaluate_like(
            expr,
            pattern,
            escape.as_deref(),
            *negated,
            *case_insensitive,
            batch,
            ctx,
            selection,
        ),
        ScalarExpr::Between {
            expr,
            low,
            high,
            negated,
        } => evaluate_between(expr, low, high, *negated, batch, ctx, selection),
        ScalarExpr::InList {
            expr,
            list,
            negated,
        } => evaluate_in_list(expr, list, *negated, batch, ctx, selection),
        ScalarExpr::ScalarSubquery {
            plan,
            outer_args,
            data_type,
        } => evaluate_scalar_subquery(plan, outer_args, *data_type, batch, ctx, selection),
        ScalarExpr::InSubquery {
            expr,
            plan,
            outer_args,
            negated,
        } => evaluate_in_subquery(expr, plan, outer_args, *negated, batch, ctx, selection),
        ScalarExpr::Exists { plan, outer_args } => {
            evaluate_exists_subquery(plan, outer_args, batch, ctx, selection)
        }
    }
}

fn array_from_value(value: &Value, data_type: DataType, rows: usize) -> Result<Array> {
    let mut builder = ArrayBuilder::with_capacity(data_type, rows);
    for _ in 0..rows {
        builder.push(value)?;
    }
    Ok(builder.finish())
}

fn outer_arg_arrays(
    outer_args: &[ScalarExpr],
    batch: &Batch,
    ctx: &EvalContext,
    selection: Option<&SelectionVector>,
) -> Result<Vec<Array>> {
    let mut arrays = Vec::with_capacity(outer_args.len());
    for arg in outer_args {
        arrays.push(evaluate_rows(arg, batch, ctx, selection)?);
    }
    Ok(arrays)
}

fn row_params(arg_arrays: &[Array], row: usize) -> Vec<Value> {
    arg_arrays
        .iter()
        .map(|array| array.value(row).unwrap_or(Value::Null))
        .collect()
}

fn evaluate_scalar_subquery(
    plan: &sqlson_planner::PhysicalPlan,
    outer_args: &[ScalarExpr],
    data_type: DataType,
    batch: &Batch,
    ctx: &EvalContext,
    selection: Option<&SelectionVector>,
) -> Result<Array> {
    let rows = selection.map_or(batch.num_rows(), SelectionVector::len);
    if outer_args.is_empty() {
        let value = run_scalar_subquery(plan, Vec::new(), ctx)?;
        return array_from_value(&value, data_type, rows);
    }
    let arg_arrays = outer_arg_arrays(outer_args, batch, ctx, selection)?;
    let mut builder = ArrayBuilder::with_capacity(data_type, rows);
    for row in 0..rows {
        let value = run_scalar_subquery(plan, row_params(&arg_arrays, row), ctx)?;
        builder.push(&value)?;
    }
    Ok(builder.finish())
}

fn evaluate_in_subquery(
    expr: &ScalarExpr,
    plan: &sqlson_planner::PhysicalPlan,
    outer_args: &[ScalarExpr],
    negated: bool,
    batch: &Batch,
    ctx: &EvalContext,
    selection: Option<&SelectionVector>,
) -> Result<Array> {
    let left = evaluate_rows(expr, batch, ctx, selection)?;
    let rows = left.len();
    let mut output = Vec::with_capacity(rows);
    if outer_args.is_empty() {
        let values = run_value_list(plan, Vec::new(), ctx)?;
        for row in 0..rows {
            let value = left.value(row).unwrap_or(Value::Null);
            output.push(in_subquery_result(&value, &values, negated)?);
        }
        return Ok(Array::Boolean(output));
    }
    let arg_arrays = outer_arg_arrays(outer_args, batch, ctx, selection)?;
    for row in 0..rows {
        let values = run_value_list(plan, row_params(&arg_arrays, row), ctx)?;
        let value = left.value(row).unwrap_or(Value::Null);
        output.push(in_subquery_result(&value, &values, negated)?);
    }
    Ok(Array::Boolean(output))
}

fn evaluate_exists_subquery(
    plan: &sqlson_planner::PhysicalPlan,
    outer_args: &[ScalarExpr],
    batch: &Batch,
    ctx: &EvalContext,
    selection: Option<&SelectionVector>,
) -> Result<Array> {
    let rows = selection.map_or(batch.num_rows(), SelectionVector::len);
    if outer_args.is_empty() {
        let exists = run_exists(plan, Vec::new(), ctx)?;
        return Ok(Array::Boolean(vec![Some(exists); rows]));
    }
    let arg_arrays = outer_arg_arrays(outer_args, batch, ctx, selection)?;
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        output.push(Some(run_exists(plan, row_params(&arg_arrays, row), ctx)?));
    }
    Ok(Array::Boolean(output))
}

fn run_scalar_subquery(
    plan: &sqlson_planner::PhysicalPlan,
    params: Vec<Value>,
    ctx: &EvalContext,
) -> Result<Value> {
    if plan.schema().len() != 1 {
        return Err(Error::semantic(format!(
            "scalar subquery must return exactly one column, found {}",
            plan.schema().len()
        )));
    }
    let mut stream = ctx.runtime.build(plan, Arc::from(params))?;
    let mut result = Value::Null;
    let mut seen = false;
    for batch in &mut stream {
        let batch = batch?;
        let rows = batch.num_rows();
        if rows == 0 {
            continue;
        }
        if seen || rows > 1 {
            return Err(Error::semantic(
                "scalar subquery returned more than one row".to_string(),
            ));
        }
        result = batch.column(0)?.value(0).unwrap_or(Value::Null);
        seen = true;
    }
    Ok(result)
}

fn run_value_list(
    plan: &sqlson_planner::PhysicalPlan,
    params: Vec<Value>,
    ctx: &EvalContext,
) -> Result<Vec<Value>> {
    if plan.schema().len() != 1 {
        return Err(Error::semantic(format!(
            "IN subquery must return exactly one column, found {}",
            plan.schema().len()
        )));
    }
    let mut stream = ctx.runtime.build(plan, Arc::from(params))?;
    let mut values = Vec::new();
    for batch in &mut stream {
        let batch = batch?;
        let column = batch.column(0)?;
        for row in 0..batch.num_rows() {
            values.push(column.value(row).unwrap_or(Value::Null));
        }
    }
    Ok(values)
}

fn run_exists(
    plan: &sqlson_planner::PhysicalPlan,
    params: Vec<Value>,
    ctx: &EvalContext,
) -> Result<bool> {
    let mut stream = ctx.runtime.build(plan, Arc::from(params))?;
    for batch in &mut stream {
        let batch = batch?;
        if batch.num_rows() > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

fn in_subquery_result(left: &Value, values: &[Value], negated: bool) -> Result<Option<bool>> {
    let outcome = if left.is_null() {
        if values.is_empty() { Some(false) } else { None }
    } else {
        let mut found = false;
        let mut saw_unknown = false;
        for candidate in values {
            match compare_values(ValueRef::from(left), ValueRef::from(candidate))? {
                None => saw_unknown = true,
                Some(Ordering::Equal) => {
                    found = true;
                    break;
                }
                Some(_) => {}
            }
        }
        if found {
            Some(true)
        } else if saw_unknown {
            None
        } else {
            Some(false)
        }
    };
    Ok(if negated {
        outcome.map(|value| !value)
    } else {
        outcome
    })
}

/// Casts every value of `array` to `target` using the shared scalar cast
/// rules in [`Value::cast_to`].
fn cast_array(array: &Array, target: CastTarget) -> Result<Array> {
    let rows = array.len();
    let data_type = target.data_type();
    let mut values = Vec::with_capacity(rows);
    for row in 0..rows {
        let value = array.value(row).unwrap_or(Value::Null);
        values.push(value.cast_to(data_type)?);
    }
    Array::from_values(values)
}

fn evaluate_case(
    operand: Option<&ScalarExpr>,
    when_then: &[(ScalarExpr, ScalarExpr)],
    else_expr: Option<&ScalarExpr>,
    data_type: DataType,
    batch: &Batch,
    ctx: &EvalContext,
    selection: Option<&SelectionVector>,
) -> Result<Array> {
    let rows = selection.map_or(batch.num_rows(), SelectionVector::len);
    let mut results = vec![Value::Null; rows];
    if rows == 0 {
        return Ok(ArrayBuilder::with_capacity(data_type, 0).finish());
    }
    let operand_array = match operand {
        Some(operand) => Some(evaluate_rows(operand, batch, ctx, selection)?),
        None => None,
    };
    // Track (output_slot, source_batch_row) so each THEN/ELSE branch runs only
    // for rows that actually select it (preserving SQL short-circuit semantics,
    // e.g. CASE WHEN x = 0 THEN 0 ELSE 10 / x END).
    let mut active: Vec<(usize, usize)> = match selection {
        Some(selection) => selection.iter().enumerate().collect(),
        None => (0..rows).map(|row| (row, row)).collect(),
    };
    for (when_expr, then_expr) in when_then {
        if active.is_empty() {
            break;
        }
        let mut active_sel = SelectionVector::with_capacity(active.len());
        active_sel.extend(active.iter().map(|&(_, batch_row)| batch_row));
        let when_array = evaluate_rows(when_expr, batch, ctx, Some(&active_sel))?;
        let mut matched = Vec::new();
        let mut remaining = Vec::new();
        for (pos, &(slot, batch_row)) in active.iter().enumerate() {
            let is_match = match &operand_array {
                Some(operand_array) => {
                    compare_values(operand_array.value_ref(slot), when_array.value_ref(pos))?
                        == Some(Ordering::Equal)
                }
                None => match &when_array {
                    Array::Boolean(values) => values.get(pos).copied().flatten() == Some(true),
                    Array::Null(_) => false,
                    other => {
                        return Err(Error::type_error(format!(
                            "CASE WHEN expects a boolean, found {}",
                            other.data_type()
                        )));
                    }
                },
            };
            if is_match {
                matched.push((slot, batch_row));
            } else {
                remaining.push((slot, batch_row));
            }
        }
        if !matched.is_empty() {
            let mut matched_sel = SelectionVector::with_capacity(matched.len());
            matched_sel.extend(matched.iter().map(|&(_, batch_row)| batch_row));
            let then_array = evaluate_rows(then_expr, batch, ctx, Some(&matched_sel))?;
            for (pos, &(slot, _)) in matched.iter().enumerate() {
                results[slot] = then_array.value(pos).unwrap_or(Value::Null);
            }
        }
        active = remaining;
    }
    if !active.is_empty() {
        if let Some(else_expr) = else_expr {
            let mut else_sel = SelectionVector::with_capacity(active.len());
            else_sel.extend(active.iter().map(|&(_, batch_row)| batch_row));
            let else_array = evaluate_rows(else_expr, batch, ctx, Some(&else_sel))?;
            for (pos, &(slot, _)) in active.iter().enumerate() {
                results[slot] = else_array.value(pos).unwrap_or(Value::Null);
            }
        }
    }
    let mut builder = ArrayBuilder::with_capacity(data_type, rows);
    for value in &results {
        builder.push(value)?;
    }
    Ok(builder.finish())
}

#[allow(clippy::too_many_arguments)]
fn evaluate_like(
    expr: &ScalarExpr,
    pattern: &ScalarExpr,
    escape: Option<&ScalarExpr>,
    negated: bool,
    case_insensitive: bool,
    batch: &Batch,
    ctx: &EvalContext,
    selection: Option<&SelectionVector>,
) -> Result<Array> {
    let text_array = evaluate_rows(expr, batch, ctx, selection)?;
    let pattern_array = evaluate_rows(pattern, batch, ctx, selection)?;
    let escape_array = match escape {
        Some(escape) => Some(evaluate_rows(escape, batch, ctx, selection)?),
        None => None,
    };
    let rows = text_array.len();
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        let escape_char = match &escape_array {
            None => None,
            Some(escape_array) => match escape_array.value_ref(row) {
                ValueRef::Null => {
                    output.push(None);
                    continue;
                }
                ValueRef::Utf8(text) => {
                    let mut chars = text.chars();
                    let Some(ch) = chars.next() else {
                        return Err(Error::type_error("LIKE ESCAPE must be a single character"));
                    };
                    if chars.next().is_some() {
                        return Err(Error::type_error("LIKE ESCAPE must be a single character"));
                    }
                    Some(ch)
                }
                other => {
                    return Err(Error::type_error(format!(
                        "LIKE ESCAPE expects text, found {}",
                        other.data_type()
                    )));
                }
            },
        };
        let (ValueRef::Utf8(text), ValueRef::Utf8(pat)) =
            (text_array.value_ref(row), pattern_array.value_ref(row))
        else {
            output.push(None);
            continue;
        };
        let matched = like_match(text, pat, escape_char, case_insensitive)?;
        output.push(Some(matched != negated));
    }
    Ok(Array::Boolean(output))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LikeToken {
    AnySeq,
    AnyOne,
    Literal(char),
}

/// Iterative two-pointer SQL `LIKE`/`ILIKE` matcher.
fn like_match(
    text: &str,
    pattern: &str,
    escape: Option<char>,
    case_insensitive: bool,
) -> Result<bool> {
    let mut tokens = Vec::new();
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        if escape == Some(ch) {
            let escaped = chars.next().ok_or_else(|| {
                Error::type_error("LIKE pattern must not end with an escape character")
            })?;
            push_like_literal(&mut tokens, escaped, case_insensitive);
        } else if ch == '%' {
            if !matches!(tokens.last(), Some(LikeToken::AnySeq)) {
                tokens.push(LikeToken::AnySeq);
            }
        } else if ch == '_' {
            tokens.push(LikeToken::AnyOne);
        } else {
            push_like_literal(&mut tokens, ch, case_insensitive);
        }
    }

    let text_chars: Vec<char> = if case_insensitive {
        text.chars().flat_map(char::to_lowercase).collect()
    } else {
        text.chars().collect()
    };

    let mut ti = 0usize;
    let mut pi = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < text_chars.len() {
        match tokens.get(pi) {
            Some(LikeToken::AnySeq) => {
                star_pi = Some(pi);
                star_ti = ti;
                pi += 1;
            }
            Some(LikeToken::AnyOne) => {
                ti += 1;
                pi += 1;
            }
            Some(LikeToken::Literal(expected)) if *expected == text_chars[ti] => {
                ti += 1;
                pi += 1;
            }
            _ => {
                if let Some(sp) = star_pi {
                    star_ti += 1;
                    ti = star_ti;
                    pi = sp + 1;
                } else {
                    return Ok(false);
                }
            }
        }
    }
    while matches!(tokens.get(pi), Some(LikeToken::AnySeq)) {
        pi += 1;
    }
    Ok(pi == tokens.len())
}

fn push_like_literal(tokens: &mut Vec<LikeToken>, ch: char, case_insensitive: bool) {
    if case_insensitive {
        for lower in ch.to_lowercase() {
            tokens.push(LikeToken::Literal(lower));
        }
    } else {
        tokens.push(LikeToken::Literal(ch));
    }
}

fn evaluate_between(
    expr: &ScalarExpr,
    low: &ScalarExpr,
    high: &ScalarExpr,
    negated: bool,
    batch: &Batch,
    ctx: &EvalContext,
    selection: Option<&SelectionVector>,
) -> Result<Array> {
    let value_array = evaluate_rows(expr, batch, ctx, selection)?;
    let low_array = evaluate_rows(low, batch, ctx, selection)?;
    let high_array = evaluate_rows(high, batch, ctx, selection)?;
    let rows = value_array.len();
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        let val = value_array.value_ref(row);
        let ge = compare_values(val, low_array.value_ref(row))?
            .map(|ordering| ordering != Ordering::Less);
        let le = compare_values(val, high_array.value_ref(row))?
            .map(|ordering| ordering != Ordering::Greater);
        let inside = match (ge, le) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        };
        output.push(if negated {
            inside.map(|value| !value)
        } else {
            inside
        });
    }
    Ok(Array::Boolean(output))
}

fn evaluate_in_list(
    expr: &ScalarExpr,
    list: &[ScalarExpr],
    negated: bool,
    batch: &Batch,
    ctx: &EvalContext,
    selection: Option<&SelectionVector>,
) -> Result<Array> {
    let left_array = evaluate_rows(expr, batch, ctx, selection)?;
    let mut item_arrays = Vec::with_capacity(list.len());
    for item in list {
        item_arrays.push(evaluate_rows(item, batch, ctx, selection)?);
    }
    let rows = left_array.len();
    let mut output = Vec::with_capacity(rows);
    let mut candidates = Vec::with_capacity(item_arrays.len());
    for row in 0..rows {
        candidates.clear();
        for item in &item_arrays {
            candidates.push(item.value(row).unwrap_or(Value::Null));
        }
        let left = left_array.value(row).unwrap_or(Value::Null);
        output.push(in_subquery_result(&left, &candidates, negated)?);
    }
    Ok(Array::Boolean(output))
}

/// Applies a scalar function to whole columns.
fn call_function(function: ScalarFunction, columns: &[Array]) -> Result<Array> {
    let rows = columns.first().map_or(0, Array::len);
    match function {
        ScalarFunction::Lower => text_map(columns, str::to_lowercase),
        ScalarFunction::Upper => text_map(columns, str::to_uppercase),
        ScalarFunction::Length => text_length(columns),
        ScalarFunction::Abs => numeric_abs(columns),
        ScalarFunction::Round => numeric_transform(columns, NumericTransform::Round),
        ScalarFunction::Floor => numeric_transform(columns, NumericTransform::Floor),
        ScalarFunction::Ceil => numeric_transform(columns, NumericTransform::Ceil),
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
        ScalarFunction::Substr => text_substr(columns, rows),
        ScalarFunction::Trim => text_trim(columns, rows, TrimMode::Both),
        ScalarFunction::Ltrim => text_trim(columns, rows, TrimMode::Start),
        ScalarFunction::Rtrim => text_trim(columns, rows, TrimMode::End),
        ScalarFunction::Concat => text_concat(columns, rows),
        ScalarFunction::Replace => text_replace(columns, rows),
        ScalarFunction::NullIf => eval_nullif(columns, rows),
        ScalarFunction::DateTrunc => eval_date_trunc(columns, rows),
        ScalarFunction::Extract => eval_extract(columns, rows),
    }
}

fn eval_date_trunc(columns: &[Array], rows: usize) -> Result<Array> {
    let (Some(unit_col), Some(target_col)) = (columns.first(), columns.get(1)) else {
        return Err(Error::Internal(
            "date_trunc expects exactly 2 arguments".to_string(),
        ));
    };
    let mut builder = ArrayBuilder::with_capacity(target_col.data_type(), rows);
    for row in 0..rows {
        let ValueRef::Utf8(unit) = unit_col.value_ref(row) else {
            builder.push_null();
            continue;
        };
        match target_col.value_ref(row) {
            ValueRef::Null => builder.push_null(),
            ValueRef::Date(date) => builder.push(&Value::Date(date.trunc(unit)?))?,
            ValueRef::Timestamp(ts) => builder.push(&Value::Timestamp(ts.trunc(unit)?))?,
            other => {
                return Err(Error::type_error(format!(
                    "date_trunc expects a date or timestamp, found {}",
                    other.data_type()
                )));
            }
        }
    }
    Ok(builder.finish())
}

fn eval_extract(columns: &[Array], rows: usize) -> Result<Array> {
    let (Some(field_col), Some(target_col)) = (columns.first(), columns.get(1)) else {
        return Err(Error::Internal(
            "extract expects exactly 2 arguments".to_string(),
        ));
    };
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        let ValueRef::Utf8(field) = field_col.value_ref(row) else {
            output.push(None);
            continue;
        };
        match target_col.value_ref(row) {
            ValueRef::Null => output.push(None),
            ValueRef::Date(date) => output.push(Some(date.extract(field)?)),
            ValueRef::Timestamp(ts) => output.push(Some(ts.extract(field)?)),
            other => {
                return Err(Error::type_error(format!(
                    "extract expects a date or timestamp, found {}",
                    other.data_type()
                )));
            }
        }
    }
    Ok(Array::Int64(output))
}

#[derive(Debug, Clone, Copy)]
enum TrimMode {
    Both,
    Start,
    End,
}

fn text_substr(columns: &[Array], rows: usize) -> Result<Array> {
    let source = columns
        .first()
        .ok_or_else(|| Error::Internal("substr is missing its text argument".to_string()))?;
    let start_col = columns
        .get(1)
        .ok_or_else(|| Error::Internal("substr is missing its start argument".to_string()))?;
    let len_col = columns.get(2);
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        let (ValueRef::Utf8(text), ValueRef::Int64(start)) =
            (source.value_ref(row), start_col.value_ref(row))
        else {
            output.push(None);
            continue;
        };
        let len = match len_col {
            None => None,
            Some(col) => match col.value_ref(row) {
                ValueRef::Int64(len) => {
                    if len < 0 {
                        return Err(Error::type_error("substr length must be non-negative"));
                    }
                    Some(len)
                }
                ValueRef::Null => {
                    output.push(None);
                    continue;
                }
                other => {
                    return Err(Error::type_error(format!(
                        "substr length expects an integer, found {}",
                        other.data_type()
                    )));
                }
            },
        };
        let start_1 = i128::from(start);
        let skip = usize::try_from((start_1 - 1).max(0)).unwrap_or(usize::MAX);
        let slice = match len {
            None => text.chars().skip(skip).collect::<String>(),
            Some(len) => {
                let end_1 = start_1 + i128::from(len);
                let eff_start = start_1.max(1);
                let take = usize::try_from((end_1 - eff_start).max(0)).unwrap_or(usize::MAX);
                text.chars().skip(skip).take(take).collect::<String>()
            }
        };
        output.push(Some(slice));
    }
    Ok(Array::Utf8(output))
}

fn text_trim(columns: &[Array], rows: usize, mode: TrimMode) -> Result<Array> {
    let source = columns
        .first()
        .ok_or_else(|| Error::Internal("trim is missing its argument".to_string()))?;
    let chars_col = columns.get(1);
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        let ValueRef::Utf8(text) = source.value_ref(row) else {
            output.push(None);
            continue;
        };
        let trimmed = match chars_col {
            None => match mode {
                TrimMode::Both => text.trim(),
                TrimMode::Start => text.trim_start(),
                TrimMode::End => text.trim_end(),
            },
            Some(col) => match col.value_ref(row) {
                ValueRef::Utf8(pattern) => {
                    let predicate = |ch: char| pattern.contains(ch);
                    match mode {
                        TrimMode::Both => text.trim_matches(predicate),
                        TrimMode::Start => text.trim_start_matches(predicate),
                        TrimMode::End => text.trim_end_matches(predicate),
                    }
                }
                ValueRef::Null => {
                    output.push(None);
                    continue;
                }
                other => {
                    return Err(Error::type_error(format!(
                        "trim expects text, found {}",
                        other.data_type()
                    )));
                }
            },
        };
        output.push(Some(trimmed.to_string()));
    }
    Ok(Array::Utf8(output))
}

fn text_concat(columns: &[Array], rows: usize) -> Result<Array> {
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        let mut text = String::new();
        for column in columns {
            let value = column.value(row).unwrap_or(Value::Null);
            if value.is_null() {
                continue;
            }
            if let Value::Utf8(part) = value.cast_to(DataType::Utf8)? {
                text.push_str(&part);
            }
        }
        output.push(Some(text));
    }
    Ok(Array::Utf8(output))
}

fn text_replace(columns: &[Array], rows: usize) -> Result<Array> {
    let (Some(source), Some(from_col), Some(to_col)) =
        (columns.first(), columns.get(1), columns.get(2))
    else {
        return Err(Error::Internal(
            "replace expects exactly 3 arguments".to_string(),
        ));
    };
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        let (ValueRef::Utf8(text), ValueRef::Utf8(from), ValueRef::Utf8(to)) = (
            source.value_ref(row),
            from_col.value_ref(row),
            to_col.value_ref(row),
        ) else {
            output.push(None);
            continue;
        };
        output.push(Some(text.replace(from, to)));
    }
    Ok(Array::Utf8(output))
}

fn eval_nullif(columns: &[Array], rows: usize) -> Result<Array> {
    let (Some(left_col), Some(right_col)) = (columns.first(), columns.get(1)) else {
        return Err(Error::Internal(
            "nullif expects exactly 2 arguments".to_string(),
        ));
    };
    let mut builder = ArrayBuilder::with_capacity(left_col.data_type(), rows);
    for row in 0..rows {
        let left_ref = left_col.value_ref(row);
        if matches!(left_ref, ValueRef::Null) {
            builder.push_null();
            continue;
        }
        if compare_values(left_ref, right_col.value_ref(row))? == Some(Ordering::Equal) {
            builder.push_null();
        } else {
            builder.push(&left_col.value(row).unwrap_or(Value::Null))?;
        }
    }
    Ok(builder.finish())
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
        Array::Decimal(values) => {
            let mut output = Vec::with_capacity(values.len());
            for value in values {
                match value {
                    Some(value) => output.push(Some(value.checked_abs()?)),
                    None => output.push(None),
                }
            }
            Ok(Array::Decimal(output))
        }
        Array::Null(rows) => Ok(Array::Null(*rows)),
        other => Err(Error::type_error(format!(
            "expected a numeric value, found {}",
            other.data_type()
        ))),
    }
}

#[derive(Debug, Clone, Copy)]
enum NumericTransform {
    Round,
    Floor,
    Ceil,
}

fn numeric_transform(columns: &[Array], transform: NumericTransform) -> Result<Array> {
    let column = columns
        .first()
        .ok_or_else(|| Error::Internal("numeric function is missing its argument".to_string()))?;
    match column {
        Array::Int64(values) => Ok(Array::Int64(values.clone())),
        Array::Float64(values) => {
            let function: fn(f64) -> f64 = match transform {
                NumericTransform::Round => f64::round,
                NumericTransform::Floor => f64::floor,
                NumericTransform::Ceil => f64::ceil,
            };
            Ok(Array::Float64(
                values.iter().map(|value| value.map(function)).collect(),
            ))
        }
        Array::Decimal(values) => {
            let mut output = Vec::with_capacity(values.len());
            for value in values {
                match value {
                    Some(value) => {
                        let transformed = match transform {
                            NumericTransform::Round => value.round()?,
                            NumericTransform::Floor => value.floor()?,
                            NumericTransform::Ceil => value.ceil()?,
                        };
                        output.push(Some(transformed));
                    }
                    None => output.push(None),
                }
            }
            Ok(Array::Decimal(output))
        }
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
        Value::Decimal(value) => Array::Decimal(vec![Some(*value); rows]),
        Value::Date(value) => Array::Date(vec![Some(*value); rows]),
        Value::Timestamp(value) => Array::Timestamp(vec![Some(*value); rows]),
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
            Array::Decimal(values) => {
                let mut output = Vec::with_capacity(values.len());
                for value in values {
                    match value {
                        Some(value) => output.push(Some(value.checked_neg()?)),
                        None => output.push(None),
                    }
                }
                Ok(Array::Decimal(output))
            }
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
    compare_values(left.value_ref(row), right.value_ref(row))
}

fn arithmetic(op: BinaryOp, left: &Array, right: &Array) -> Result<Array> {
    match (op, left.data_type(), right.data_type()) {
        (BinaryOp::Add, DataType::Date, DataType::Int64 | DataType::Null) => {
            return date_add_days(left, right, false);
        }
        (BinaryOp::Add, DataType::Int64 | DataType::Null, DataType::Date) => {
            return date_add_days(right, left, false);
        }
        (BinaryOp::Subtract, DataType::Date, DataType::Int64 | DataType::Null) => {
            return date_add_days(left, right, true);
        }
        (BinaryOp::Subtract, DataType::Date, DataType::Date) => {
            return date_diff_days(left, right);
        }
        _ => {}
    }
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
        DataType::Decimal => {
            let left = to_decimal(left)?;
            let right = to_decimal(right)?;
            let mut output = Vec::with_capacity(left.len());
            for (left, right) in left.iter().zip(&right) {
                output.push(match (left, right) {
                    (Some(left), Some(right)) => Some(decimal_operation(op, *left, *right)?),
                    _ => None,
                });
            }
            Ok(Array::Decimal(output))
        }
        _ => Ok(Array::Null(left.len().max(right.len()))),
    }
}

fn date_add_days(dates: &Array, days: &Array, subtract: bool) -> Result<Array> {
    let rows = dates.len().max(days.len());
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        let (ValueRef::Date(date), ValueRef::Int64(delta)) =
            (dates.value_ref(row), days.value_ref(row))
        else {
            output.push(None);
            continue;
        };
        let result = if subtract {
            date.checked_sub_days(delta)?
        } else {
            date.checked_add_days(delta)?
        };
        output.push(Some(result));
    }
    Ok(Array::Date(output))
}

fn date_diff_days(left: &Array, right: &Array) -> Result<Array> {
    let rows = left.len().max(right.len());
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        let (ValueRef::Date(lhs), ValueRef::Date(rhs)) =
            (left.value_ref(row), right.value_ref(row))
        else {
            output.push(None);
            continue;
        };
        output.push(Some(lhs.diff_days(rhs)));
    }
    Ok(Array::Int64(output))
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

fn decimal_operation(op: BinaryOp, left: Decimal, right: Decimal) -> Result<Decimal> {
    match op {
        BinaryOp::Add => left.checked_add(right),
        BinaryOp::Subtract => left.checked_sub(right),
        BinaryOp::Multiply => left.checked_mul(right),
        BinaryOp::Divide => left.checked_div(right),
        BinaryOp::Modulo => left.checked_rem(right),
        other => Err(Error::Internal(format!(
            "{} is not an arithmetic operator",
            other.as_str()
        ))),
    }
}

fn to_decimal(array: &Array) -> Result<Vec<Option<Decimal>>> {
    match array {
        Array::Decimal(values) => Ok(values.clone()),
        Array::Int64(values) => Ok(values
            .iter()
            .map(|value| value.map(Decimal::from_i64))
            .collect()),
        Array::Null(rows) => Ok(vec![None; *rows]),
        other => Err(Error::type_error(format!(
            "expected a decimal value, found {}",
            other.data_type()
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
            .map(|value| value.map(int64_to_float64))
            .collect()),
        Array::Decimal(values) => Ok(values
            .iter()
            .map(|value| value.map(Decimal::to_f64))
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

    use sqlson_types::{BatchStream, Catalog, Field, Result, Schema};

    use crate::Runtime;

    struct EmptyCatalog;

    impl Catalog for EmptyCatalog {
        fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
            Err(Error::semantic(format!("unknown table '{table}'")))
        }

        fn table_names(&self) -> Result<Vec<String>> {
            Ok(Vec::new())
        }

        fn scan(&self, _table: &str, _projection: &[usize]) -> Result<Box<dyn BatchStream>> {
            Ok(Box::new(std::iter::empty::<Result<Batch>>()))
        }
    }

    fn context() -> EvalContext {
        EvalContext {
            runtime: Runtime::new(Arc::new(EmptyCatalog)),
            params: Arc::from(Vec::<Value>::new()),
        }
    }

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
        let array = evaluate(&expr, &batch, &context()).unwrap();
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
        let array = evaluate(&expr, &batch, &context()).unwrap();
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
        let array = evaluate(&expr, &batch, &context()).unwrap();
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
        let error = evaluate(&expr, &batch, &context()).unwrap_err();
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
            evaluate(&text, &batch, &context()).unwrap(),
            Array::Utf8(vec![Some("1".to_string()), Some("2".to_string()), None])
        );
        let truncated = ScalarExpr::Cast {
            expr: Box::new(column(1)),
            target: CastTarget::Int64,
        };
        assert_eq!(
            evaluate(&truncated, &batch, &context()).unwrap(),
            Array::Int64(vec![Some(1), None, Some(3)])
        );
    }

    #[test]
    fn casts_validate_float_to_int_range_and_nan() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, true)]));
        let make = |value: Option<f64>| {
            let batch =
                Batch::try_new(Arc::clone(&schema), vec![Array::Float64(vec![value])]).unwrap();
            let expr = ScalarExpr::Cast {
                expr: Box::new(ScalarExpr::Column {
                    index: 0,
                    data_type: DataType::Float64,
                    name: "x".to_string(),
                }),
                target: CastTarget::Int64,
            };
            evaluate(&expr, &batch, &context())
        };
        assert_eq!(
            make(Some(-(2f64.powi(63)))).unwrap(),
            Array::Int64(vec![Some(i64::MIN)])
        );
        for value in [f64::NAN, 2f64.powi(63), f64::INFINITY, f64::NEG_INFINITY] {
            let error = make(Some(value)).unwrap_err();
            assert!(
                error.to_string().contains("out of range"),
                "{value}: {error}"
            );
        }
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
            evaluate(&upper, &batch, &context()).unwrap(),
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
            evaluate(&length, &batch, &context()).unwrap(),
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
            evaluate(&expr, &batch, &context()).unwrap(),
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
        let array = evaluate(&expr, &batch, &context()).unwrap();
        assert_eq!(
            array,
            Array::Boolean(vec![Some(true), Some(true), Some(false)])
        );
    }
    fn decimal_batch() -> Batch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("price", DataType::Decimal, true),
            Field::new("qty", DataType::Int64, true),
        ]));
        Batch::try_new(
            schema,
            vec![
                Array::Decimal(vec![
                    Some(Decimal::parse("1.50").unwrap()),
                    Some(Decimal::parse("2.00").unwrap()),
                    None,
                ]),
                Array::Int64(vec![Some(2), None, Some(3)]),
            ],
        )
        .unwrap()
    }

    #[test]
    fn evaluates_decimal_arithmetic_comparisons_and_functions() {
        let batch = decimal_batch();
        let price = ScalarExpr::Column {
            index: 0,
            data_type: DataType::Decimal,
            name: "price".to_string(),
        };
        let qty = ScalarExpr::Column {
            index: 1,
            data_type: DataType::Int64,
            name: "qty".to_string(),
        };

        let add = ScalarExpr::Binary {
            op: BinaryOp::Add,
            left: Box::new(price.clone()),
            right: Box::new(qty.clone()),
        };
        assert_eq!(
            evaluate(&add, &batch, &context()).unwrap(),
            Array::Decimal(vec![Some(Decimal::parse("3.50").unwrap()), None, None,])
        );

        let mixed = ScalarExpr::Binary {
            op: BinaryOp::Multiply,
            left: Box::new(price.clone()),
            right: Box::new(ScalarExpr::Literal(Value::Float64(0.5))),
        };
        assert_eq!(
            evaluate(&mixed, &batch, &context()).unwrap(),
            Array::Float64(vec![Some(0.75), Some(1.0), None])
        );

        let compare = ScalarExpr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(price.clone()),
            right: Box::new(ScalarExpr::Literal(Value::Decimal(
                Decimal::parse("1.75").unwrap(),
            ))),
        };
        assert_eq!(
            evaluate(&compare, &batch, &context()).unwrap(),
            Array::Boolean(vec![Some(false), Some(true), None])
        );

        let rounded = ScalarExpr::Function {
            function: ScalarFunction::Round,
            args: vec![price.clone()],
        };
        assert_eq!(
            evaluate(&rounded, &batch, &context()).unwrap(),
            Array::Decimal(vec![
                Some(Decimal::parse("2").unwrap()),
                Some(Decimal::parse("2").unwrap()),
                None,
            ])
        );

        let ceiling = ScalarExpr::Function {
            function: ScalarFunction::Ceil,
            args: vec![price],
        };
        assert_eq!(
            evaluate(&ceiling, &batch, &context()).unwrap(),
            Array::Decimal(vec![
                Some(Decimal::parse("2").unwrap()),
                Some(Decimal::parse("2").unwrap()),
                None,
            ])
        );

        let cast = ScalarExpr::Cast {
            expr: Box::new(qty),
            target: CastTarget::Decimal,
        };
        assert_eq!(
            evaluate(&cast, &batch, &context()).unwrap(),
            Array::Decimal(vec![
                Some(Decimal::from_i64(2)),
                None,
                Some(Decimal::from_i64(3)),
            ])
        );
    }

    #[test]
    fn in_subquery_null_semantics_follow_three_valued_logic() {
        assert_eq!(
            in_subquery_result(&Value::Null, &[], false).unwrap(),
            Some(false)
        );
        assert_eq!(
            in_subquery_result(&Value::Null, &[Value::Int64(1)], false).unwrap(),
            None
        );
        assert_eq!(
            in_subquery_result(&Value::Null, &[Value::Int64(1)], true).unwrap(),
            None
        );
        assert_eq!(
            in_subquery_result(&Value::Int64(2), &[Value::Int64(1), Value::Null], false).unwrap(),
            None
        );
        assert_eq!(
            in_subquery_result(&Value::Int64(2), &[Value::Int64(1), Value::Null], true).unwrap(),
            None
        );
        assert_eq!(
            in_subquery_result(&Value::Int64(2), &[Value::Int64(1)], true).unwrap(),
            Some(true)
        );
        assert_eq!(
            in_subquery_result(&Value::Int64(2), &[Value::Int64(2), Value::Null], true).unwrap(),
            Some(false)
        );
    }
}
