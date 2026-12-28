//! Planning for write statements and statement dispatch.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use sqlson_parser::{
    ColumnDefinition, ColumnRef, CopyDirection, CopyFormat, CopyTarget, CreateTableBody, Expr,
    InsertSource, Select, SelectItem, Statement, TableRef,
};
use sqlson_types::{Catalog, DataType, Error, Field, Result, Schema};

use crate::expr::ScalarExpr;
use crate::physical::PhysicalPlan;

/// A planned statement ready for the executor.
#[derive(Debug, Clone)]
pub enum PlannedStatement {
    /// A read-only query.
    Query(PhysicalPlan),
    /// `CREATE TABLE ... AS SELECT ...`.
    CreateTableAs {
        /// Target table name.
        name: String,
        /// Leave an existing table untouched when true.
        if_not_exists: bool,
        /// Query producing the rows.
        query: PhysicalPlan,
        /// Schema of the new table, with fields qualified by the table name.
        target_schema: Arc<Schema>,
    },
    /// `CREATE TABLE name (columns...)`.
    CreateTable {
        /// Target table name.
        name: String,
        /// Leave an existing table untouched when true.
        if_not_exists: bool,
        /// Schema of the new table, with fields qualified by the table name.
        schema: Arc<Schema>,
    },
    /// `INSERT INTO ... VALUES (...)`.
    InsertValues {
        /// Target table name.
        table: String,
        /// Current schema of the target table.
        target_schema: Arc<Schema>,
        /// Source position to target column position mapping.
        column_indices: Vec<usize>,
        /// Bound constant expressions, one row per values tuple.
        rows: Vec<Vec<ScalarExpr>>,
    },
    /// `INSERT INTO ... SELECT ...`.
    InsertQuery {
        /// Target table name.
        table: String,
        /// Current schema of the target table.
        target_schema: Arc<Schema>,
        /// Source position to target column position mapping.
        column_indices: Vec<usize>,
        /// Query producing source rows.
        query: PhysicalPlan,
    },
    /// `COPY table FROM 'path'`.
    CopyFrom {
        /// Target table name, created from the file if it does not exist.
        table: String,
        /// Optional explicit target column names.
        columns: Option<Vec<String>>,
        /// Source file path.
        path: String,
        /// File format (`CSV` or `PARQUET`).
        format: CopyFormat,
        /// Field delimiter (CSV only).
        delimiter: u8,
        /// Whether the source CSV has a header row (CSV only).
        header: bool,
    },
    /// `COPY table|(query) TO 'path'`.
    CopyTo {
        /// Query producing the rows to write.
        plan: PhysicalPlan,
        /// Destination file path.
        path: String,
        /// File format (`CSV` or `PARQUET`).
        format: CopyFormat,
        /// Field delimiter (CSV only).
        delimiter: u8,
        /// Whether to write a header row (CSV only).
        header: bool,
    },
    /// `DROP TABLE name`.
    DropTable {
        /// Table to drop.
        name: String,
        /// Ignore a missing table when true.
        if_exists: bool,
    },
}

impl fmt::Display for PlannedStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Query(plan) => write!(f, "{plan}"),
            Self::CreateTableAs {
                name,
                if_not_exists,
                query,
                ..
            } => {
                writeln!(
                    f,
                    "CreateTableAs {name}{}",
                    if *if_not_exists { " IF NOT EXISTS" } else { "" }
                )?;
                write!(f, "{query}")
            }
            Self::CreateTable {
                name,
                if_not_exists,
                schema,
            } => {
                let columns = schema
                    .fields()
                    .iter()
                    .map(|field| format!("{} {}", field.name, field.data_type))
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(
                    f,
                    "CreateTable {name}{} [{columns}]",
                    if *if_not_exists { " IF NOT EXISTS" } else { "" }
                )
            }
            Self::InsertValues {
                table,
                target_schema,
                column_indices,
                rows,
            } => {
                let columns = column_indices
                    .iter()
                    .filter_map(|index| target_schema.field(*index))
                    .map(|field| field.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(f, "InsertValues {table} ({columns}) rows={}", rows.len())
            }
            Self::InsertQuery {
                table,
                target_schema,
                column_indices,
                query,
            } => {
                let columns = column_indices
                    .iter()
                    .filter_map(|index| target_schema.field(*index))
                    .map(|field| field.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(f, "InsertQuery {table} ({columns})")?;
                write!(f, "{query}")
            }
            Self::CopyFrom {
                table,
                columns,
                path,
                format,
                delimiter,
                header,
            } => {
                let columns = columns
                    .as_ref()
                    .map(|columns| format!(" ({})", columns.join(", ")))
                    .unwrap_or_default();
                match format {
                    CopyFormat::Csv => writeln!(
                        f,
                        "CopyFrom {table}{columns} path={path} delimiter={} header={header}",
                        char::from(*delimiter)
                    ),
                    CopyFormat::Parquet => {
                        writeln!(f, "CopyFrom {table}{columns} path={path} format=parquet")
                    }
                }
            }
            Self::CopyTo {
                plan,
                path,
                format,
                delimiter,
                header,
            } => {
                match format {
                    CopyFormat::Csv => writeln!(
                        f,
                        "CopyTo path={path} delimiter={} header={header}",
                        char::from(*delimiter)
                    )?,
                    CopyFormat::Parquet => writeln!(f, "CopyTo path={path} format=parquet")?,
                }
                write!(f, "{plan}")
            }
            Self::DropTable { name, if_exists } => {
                writeln!(
                    f,
                    "DropTable {name}{}",
                    if *if_exists { " IF EXISTS" } else { "" }
                )
            }
        }
    }
}

/// Plans a parsed statement.
pub(crate) fn plan_statement(
    statement: &Statement,
    catalog: &dyn Catalog,
) -> Result<PlannedStatement> {
    match statement {
        Statement::Select(select) => Ok(PlannedStatement::Query(crate::plan(select, catalog)?)),
        Statement::CreateTable(create) => match &create.body {
            CreateTableBody::As(select) => {
                let query = crate::plan(select.as_ref(), catalog)?;
                let target_schema = create_table_as_schema(&create.name, query.schema())?;
                Ok(PlannedStatement::CreateTableAs {
                    name: create.name.clone(),
                    if_not_exists: create.if_not_exists,
                    query,
                    target_schema,
                })
            }
            CreateTableBody::Columns(columns) => {
                let schema = build_table_schema(&create.name, columns)?;
                Ok(PlannedStatement::CreateTable {
                    name: create.name.clone(),
                    if_not_exists: create.if_not_exists,
                    schema,
                })
            }
        },
        Statement::Insert(insert) => {
            let target_schema = catalog.table_schema(&insert.table)?;
            let column_indices = resolve_insert_columns(&target_schema, insert.columns.as_deref())?;
            match &insert.source {
                InsertSource::Values(rows) => {
                    let mut bound_rows = Vec::with_capacity(rows.len());
                    for row in rows {
                        if row.len() != column_indices.len() {
                            return Err(Error::semantic(format!(
                                "INSERT row has {} values but {} target column(s) were specified",
                                row.len(),
                                column_indices.len()
                            )));
                        }
                        let mut bound_row = Vec::with_capacity(row.len());
                        for expr in row {
                            let lowered = crate::logical::lower_constant_expr(expr, catalog)?;
                            bound_row.push(crate::physical::bind_constant_expr(&lowered, catalog)?);
                        }
                        bound_rows.push(bound_row);
                    }
                    Ok(PlannedStatement::InsertValues {
                        table: insert.table.clone(),
                        target_schema,
                        column_indices,
                        rows: bound_rows,
                    })
                }
                InsertSource::Query(select) => {
                    let query = crate::plan(select.as_ref(), catalog)?;
                    let source_count = query.schema().len();
                    if source_count != column_indices.len() {
                        return Err(Error::semantic(format!(
                            "INSERT query returns {source_count} column(s) but {} target column(s) were specified",
                            column_indices.len()
                        )));
                    }
                    Ok(PlannedStatement::InsertQuery {
                        table: insert.table.clone(),
                        target_schema,
                        column_indices,
                        query,
                    })
                }
            }
        }
        Statement::Copy(copy) => match copy.direction {
            CopyDirection::From => {
                let (table, columns) = match &copy.target {
                    CopyTarget::Table { name, columns } => (name.clone(), columns.clone()),
                    CopyTarget::Query(_) => {
                        return Err(Error::semantic(
                            "COPY ... FROM requires a table target".to_string(),
                        ));
                    }
                };
                if let Some(columns) = &columns {
                    validate_column_names(columns)?;
                    if let Ok(schema) = catalog.table_schema(&table) {
                        resolve_insert_columns(&schema, Some(columns))?;
                    }
                }
                Ok(PlannedStatement::CopyFrom {
                    table,
                    columns,
                    path: copy.path.clone(),
                    format: copy.options.format,
                    delimiter: copy.options.delimiter,
                    header: copy.options.header,
                })
            }
            CopyDirection::To => {
                let plan = match &copy.target {
                    CopyTarget::Query(select) => crate::plan(select.as_ref(), catalog)?,
                    CopyTarget::Table { name, columns } => {
                        let select = copy_table_select(name, columns.as_deref())?;
                        crate::plan(&select, catalog)?
                    }
                };
                Ok(PlannedStatement::CopyTo {
                    plan,
                    path: copy.path.clone(),
                    format: copy.options.format,
                    delimiter: copy.options.delimiter,
                    header: copy.options.header,
                })
            }
        },
        Statement::DropTable { name, if_exists } => Ok(PlannedStatement::DropTable {
            name: name.clone(),
            if_exists: *if_exists,
        }),
    }
}

fn create_table_as_schema(name: &str, source: &Schema) -> Result<Arc<Schema>> {
    let headers = source.headers();
    let mut fields = Vec::with_capacity(headers.len());
    for (field, header) in source.fields().iter().zip(headers) {
        let data_type = if field.data_type == DataType::Null {
            DataType::Utf8
        } else {
            field.data_type
        };
        fields.push(Field::qualified(name, header, data_type, true));
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn build_table_schema(name: &str, columns: &[ColumnDefinition]) -> Result<Arc<Schema>> {
    if columns.is_empty() {
        return Err(Error::semantic(
            "CREATE TABLE requires at least one column".to_string(),
        ));
    }
    let mut seen = HashSet::new();
    let mut fields = Vec::with_capacity(columns.len());
    for column in columns {
        if column.name.is_empty() {
            return Err(Error::semantic(
                "CREATE TABLE column names must not be empty".to_string(),
            ));
        }
        if !seen.insert(column.name.clone()) {
            return Err(Error::semantic(format!(
                "duplicate column name '{}' in CREATE TABLE",
                column.name
            )));
        }
        if column.data_type == DataType::Null {
            return Err(Error::semantic(
                "NULL is not a valid column type".to_string(),
            ));
        }
        fields.push(Field::qualified(
            name,
            column.name.clone(),
            column.data_type,
            column.nullable,
        ));
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn resolve_insert_columns(schema: &Schema, columns: Option<&[String]>) -> Result<Vec<usize>> {
    match columns {
        None => Ok((0..schema.len()).collect()),
        Some(columns) => {
            validate_column_names(columns)?;
            let mut indices = Vec::with_capacity(columns.len());
            let mut seen = HashSet::new();
            for name in columns {
                let index = schema.index_of(None, name)?;
                if !seen.insert(index) {
                    return Err(Error::semantic(format!(
                        "column '{name}' is specified more than once"
                    )));
                }
                indices.push(index);
            }
            Ok(indices)
        }
    }
}

fn validate_column_names(columns: &[String]) -> Result<()> {
    if columns.is_empty() {
        return Err(Error::semantic(
            "the column list must contain at least one column".to_string(),
        ));
    }
    let mut seen = HashSet::new();
    for column in columns {
        if !seen.insert(column.as_str()) {
            return Err(Error::semantic(format!(
                "column '{column}' is specified more than once"
            )));
        }
    }
    Ok(())
}

fn copy_table_select(name: &str, columns: Option<&[String]>) -> Result<Select> {
    let projection = match columns {
        Some(columns) => {
            validate_column_names(columns)?;
            columns
                .iter()
                .map(|column| SelectItem {
                    expr: Expr::Column(ColumnRef {
                        relation: None,
                        name: column.clone(),
                    }),
                    alias: None,
                })
                .collect()
        }
        None => vec![SelectItem {
            expr: Expr::Wildcard,
            alias: None,
        }],
    };
    Ok(Select {
        ctes: Vec::new(),
        distinct: false,
        projection,
        from: Some(TableRef::Table {
            name: name.to_string(),
            alias: None,
        }),
        joins: Vec::new(),
        selection: None,
        group_by: Vec::new(),
        order_by: Vec::new(),
        having: None,
        limit: None,
        offset: None,
        set_op: None,
    })
}
