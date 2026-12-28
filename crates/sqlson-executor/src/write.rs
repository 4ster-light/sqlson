//! Execution of write statements.

use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use sqlson_planner::{CopyFormat, PhysicalPlan, PlannedStatement, ScalarExpr};
use sqlson_types::{Array, Batch, DataType, Error, Field, Result, Schema, Value};

use crate::eval::evaluate;
use crate::{EvalContext, Executor, Runtime};

static COPY_TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

impl Executor {
    /// Executes a planned write statement and returns the affected row count.
    pub fn execute_write(&self, statement: &PlannedStatement) -> Result<usize> {
        match statement {
            PlannedStatement::Query(_) => Err(Error::Internal(
                "execute_write called with a query plan".to_string(),
            )),
            PlannedStatement::CreateTableAs {
                name,
                if_not_exists,
                query,
                target_schema,
            } => {
                let source_rows = self.collect_plan_rows(query)?;
                let rows = source_rows
                    .into_iter()
                    .map(|row| finalize_row(row, target_schema))
                    .collect::<Result<Vec<_>>>()?;
                self.write_catalog
                    .create_table(name, target_schema, rows, *if_not_exists)
            }
            PlannedStatement::CreateTable {
                name,
                if_not_exists,
                schema,
            } => self
                .write_catalog
                .create_table(name, schema, Vec::new(), *if_not_exists),
            PlannedStatement::InsertValues {
                table,
                target_schema,
                column_indices,
                rows,
            } => {
                let mut full_rows = Vec::with_capacity(rows.len());
                for values in rows {
                    if values.len() != column_indices.len() {
                        return Err(Error::Internal(
                            "INSERT values row does not match its column mapping".to_string(),
                        ));
                    }
                    let mut row = vec![Value::Null; target_schema.len()];
                    for (expr, target_index) in values.iter().zip(column_indices) {
                        let value = self.evaluate_constant(expr)?;
                        if let Some(slot) = row.get_mut(*target_index) {
                            *slot = value;
                        }
                    }
                    full_rows.push(finalize_row(row, target_schema)?);
                }
                self.write_catalog.insert_rows(table, full_rows)
            }
            PlannedStatement::InsertQuery {
                table,
                target_schema,
                column_indices,
                query,
            } => {
                let source_rows = self.collect_plan_rows(query)?;
                let mut full_rows = Vec::with_capacity(source_rows.len());
                for source in source_rows {
                    if source.len() != column_indices.len() {
                        return Err(Error::Internal(
                            "INSERT query row does not match its column mapping".to_string(),
                        ));
                    }
                    let mut row = vec![Value::Null; target_schema.len()];
                    for (value, target_index) in source.into_iter().zip(column_indices) {
                        if let Some(slot) = row.get_mut(*target_index) {
                            *slot = value;
                        }
                    }
                    full_rows.push(finalize_row(row, target_schema)?);
                }
                self.write_catalog.insert_rows(table, full_rows)
            }
            PlannedStatement::CopyFrom {
                table,
                columns,
                path,
                format,
                delimiter,
                header,
            } => match format {
                CopyFormat::Csv => self.write_catalog.copy_from_csv(
                    table,
                    columns.as_deref(),
                    Path::new(path),
                    *delimiter,
                    *header,
                ),
                CopyFormat::Parquet => Err(Error::unsupported(
                    "COPY with FORMAT PARQUET must be executed through sqlson::Engine",
                )),
            },
            PlannedStatement::CopyTo {
                plan,
                path,
                format,
                delimiter,
                header,
            } => match format {
                CopyFormat::Csv => self.execute_copy_to(plan, Path::new(path), *delimiter, *header),
                CopyFormat::Parquet => Err(Error::unsupported(
                    "COPY with FORMAT PARQUET must be executed through sqlson::Engine",
                )),
            },
            PlannedStatement::DropTable { name, if_exists } => {
                self.write_catalog.drop_table(name, *if_exists)?;
                Ok(0)
            }
        }
    }

    fn collect_plan_rows(&self, plan: &PhysicalPlan) -> Result<Vec<Vec<Value>>> {
        let mut stream = self.execute(plan)?;
        let mut rows = Vec::new();
        for batch in stream.by_ref() {
            let batch = batch?;
            for row in batch.rows() {
                rows.push(row);
            }
        }
        Ok(rows)
    }

    fn execute_copy_to(
        &self,
        plan: &PhysicalPlan,
        path: &Path,
        delimiter: u8,
        header: bool,
    ) -> Result<usize> {
        let headers = plan.schema().headers();
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let file_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::semantic("COPY TO requires a file path".to_string()))?;
        fs::create_dir_all(parent).map_err(|error| Error::io(parent, error))?;
        let counter = COPY_TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let temp_path = parent.join(format!(".{file_name}.tmp-{}-{counter}", std::process::id()));
        let outcome = self.write_csv_to_temp(plan, &temp_path, &headers, delimiter, header);
        match outcome {
            Ok(rows) => {
                if let Err(error) = fs::rename(&temp_path, path) {
                    let _ = fs::remove_file(&temp_path);
                    return Err(Error::io(path, error));
                }
                Ok(rows)
            }
            Err(error) => {
                let _ = fs::remove_file(&temp_path);
                Err(error)
            }
        }
    }

    fn write_csv_to_temp(
        &self,
        plan: &PhysicalPlan,
        temp_path: &Path,
        headers: &[String],
        delimiter: u8,
        header: bool,
    ) -> Result<usize> {
        let file = File::create(temp_path).map_err(|error| Error::io(temp_path, error))?;
        let mut writer = BufWriter::new(file);
        if header {
            let cells: Vec<String> = headers
                .iter()
                .map(|name| csv_field(name, delimiter))
                .collect();
            write_csv_record(&mut writer, &cells, delimiter)
                .map_err(|error| Error::io(temp_path, error))?;
        }
        let mut rows = 0usize;
        let mut stream = self.execute(plan)?;
        for batch in stream.by_ref() {
            let batch = batch?;
            for row in batch.rows() {
                let cells: Vec<String> = row
                    .iter()
                    .map(|value| csv_value(value, delimiter))
                    .collect();
                write_csv_record(&mut writer, &cells, delimiter)
                    .map_err(|error| Error::io(temp_path, error))?;
                rows += 1;
            }
        }
        writer
            .flush()
            .map_err(|error| Error::io(temp_path, error))?;
        let file = writer
            .into_inner()
            .map_err(|error| Error::io(temp_path, error.into_error()))?;
        file.sync_all()
            .map_err(|error| Error::io(temp_path, error))?;
        Ok(rows)
    }

    fn evaluate_constant(&self, expr: &ScalarExpr) -> Result<Value> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "__value",
            DataType::Int64,
            true,
        )]));
        let batch = Batch::try_new(schema, vec![Array::Int64(vec![None])])?;
        let runtime = Runtime::new(Arc::clone(&self.catalog));
        let ctx = EvalContext {
            runtime,
            params: Arc::from(Vec::<Value>::new()),
        };
        let column = evaluate(expr, &batch, &ctx)?;
        Ok(column.value(0).unwrap_or(Value::Null))
    }
}

fn write_csv_record(
    writer: &mut dyn Write,
    cells: &[String],
    delimiter: u8,
) -> std::io::Result<()> {
    for (index, cell) in cells.iter().enumerate() {
        if index > 0 {
            writer.write_all(&[delimiter])?;
        }
        writer.write_all(cell.as_bytes())?;
    }
    writer.write_all(b"\n")
}

fn csv_field(text: &str, delimiter: u8) -> String {
    let needs_quotes = text.chars().any(|character| {
        character == char::from(delimiter)
            || character == '"'
            || character == '\n'
            || character == '\r'
    });
    if needs_quotes {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text.to_string()
    }
}

fn csv_value(value: &Value, delimiter: u8) -> String {
    match value {
        Value::Null => String::new(),
        Value::Boolean(value) => value.to_string(),
        Value::Int64(value) => value.to_string(),
        Value::Float64(value) => format!("{value:?}"),
        Value::Decimal(value) => value.to_string(),
        Value::Date(value) => value.to_string(),
        Value::Timestamp(value) => value.to_string(),
        Value::Utf8(value) => csv_field(value, delimiter),
    }
}

fn finalize_row(mut row: Vec<Value>, schema: &Schema) -> Result<Vec<Value>> {
    if row.len() != schema.len() {
        return Err(Error::Internal(format!(
            "row has {} values but target schema has {} fields",
            row.len(),
            schema.len()
        )));
    }
    for (index, field) in schema.fields().iter().enumerate() {
        let value = row.get(index).cloned().unwrap_or(Value::Null);
        let checked = if value.is_null() {
            if !field.nullable {
                return Err(Error::type_error(format!(
                    "column '{}' is NOT NULL but value is NULL",
                    field.name
                )));
            }
            Value::Null
        } else if value.data_type() == field.data_type {
            value
        } else {
            value.cast_to(field.data_type)?
        };
        if let Some(slot) = row.get_mut(index) {
            *slot = checked;
        }
    }
    Ok(row)
}
