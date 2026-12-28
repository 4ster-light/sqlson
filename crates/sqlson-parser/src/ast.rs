//! Abstract syntax tree produced by the parser.
//!
//! The AST is deliberately close to SQL text: it holds no types or resolved
//! column positions. The planner performs name resolution and typing.

use std::fmt;

use sqlson_types::DataType;

/// A common table expression from a `WITH` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct Cte {
    /// Name the CTE is referenced by in `FROM`.
    pub name: String,
    /// Optional explicit output column names, empty when omitted.
    pub columns: Vec<String>,
    /// Query producing the CTE rows.
    pub query: Box<Select>,
}

/// A complete SQL statement.
///
/// `Select` carries the full query AST including CTEs; keeping it inline
/// preserves the public statement API while the parser holds one statement at
/// a time.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    /// A `SELECT` query.
    Select(Select),
    /// `CREATE TABLE ... AS SELECT ...` or `CREATE TABLE ... (...)`.
    CreateTable(CreateTable),
    /// `INSERT INTO ...`.
    Insert(Insert),
    /// `COPY ... FROM/TO ...`.
    Copy(Copy),
    /// `DROP TABLE ...`.
    DropTable {
        /// Table to drop.
        name: String,
        /// Ignore a missing table when true (`IF EXISTS`).
        if_exists: bool,
    },
}

/// A `CREATE TABLE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTable {
    /// Name of the new table.
    pub name: String,
    /// Leave an existing table untouched when true (`IF NOT EXISTS`).
    pub if_not_exists: bool,
    /// Either an `AS SELECT ...` query or an explicit column list.
    pub body: CreateTableBody,
}

/// Body of a `CREATE TABLE` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum CreateTableBody {
    /// `CREATE TABLE name AS SELECT ...`.
    As(Box<Select>),
    /// `CREATE TABLE name (column type, ...)`.
    Columns(Vec<ColumnDefinition>),
}

/// One column in `CREATE TABLE name (...)`.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDefinition {
    /// Column name.
    pub name: String,
    /// Column type.
    pub data_type: DataType,
    /// Whether the column accepts nulls; true unless `NOT NULL` was written.
    pub nullable: bool,
}

/// An `INSERT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct Insert {
    /// Target table name.
    pub table: String,
    /// Optional explicit target column names.
    pub columns: Option<Vec<String>>,
    /// Values or a query supplying the rows.
    pub source: InsertSource,
}

/// Source of rows for `INSERT`.
#[derive(Debug, Clone, PartialEq)]
pub enum InsertSource {
    /// `VALUES (...), (...)`.
    Values(Vec<Vec<Expr>>),
    /// `INSERT INTO ... SELECT ...`.
    Query(Box<Select>),
}

/// A `COPY` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct Copy {
    /// Table or query being copied.
    pub target: CopyTarget,
    /// Direction of the copy.
    pub direction: CopyDirection,
    /// Path of the CSV file.
    pub path: String,
    /// Formatting and parsing options.
    pub options: CopyOptions,
}

/// What a `COPY` statement reads from or writes to.
#[derive(Debug, Clone, PartialEq)]
pub enum CopyTarget {
    /// `COPY table [(columns)] ...`.
    Table {
        /// Table name.
        name: String,
        /// Optional column names for `COPY TO` or positional target columns
        /// for `COPY FROM`.
        columns: Option<Vec<String>>,
    },
    /// `COPY (SELECT ...) TO ...`.
    Query(Box<Select>),
}

/// Direction of a `COPY` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyDirection {
    /// `COPY ... FROM 'path'` loads rows.
    From,
    /// `COPY ... TO 'path'` writes rows.
    To,
}

/// File format used by a `COPY` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CopyFormat {
    /// Comma/delimiter-separated text file.
    #[default]
    Csv,
    /// Apache Parquet file.
    Parquet,
}

/// Options attached to `COPY`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyOptions {
    /// File format (`CSV` by default, or inferred from a `.parquet` path).
    pub format: CopyFormat,
    /// Field delimiter for CSV, `,` by default.
    pub delimiter: u8,
    /// Whether the CSV file contains a header record; true by default.
    pub header: bool,
}

impl Default for CopyOptions {
    fn default() -> Self {
        Self {
            format: CopyFormat::Csv,
            delimiter: b',',
            header: true,
        }
    }
}

/// Set operator combining two query branches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOperator {
    /// `UNION`
    Union,
    /// `INTERSECT`
    Intersect,
    /// `EXCEPT`
    Except,
}

impl SetOperator {
    /// Canonical SQL spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Union => "UNION",
            Self::Intersect => "INTERSECT",
            Self::Except => "EXCEPT",
        }
    }
}

/// A binary set operation between two query blocks.
#[derive(Debug, Clone, PartialEq)]
pub struct SetOperation {
    /// Operator (`UNION`, `INTERSECT`, or `EXCEPT`).
    pub op: SetOperator,
    /// True when `ALL` was specified (preserving duplicate multiplicity).
    pub all: bool,
    /// Left query branch.
    pub left: Box<Select>,
    /// Right query branch.
    pub right: Box<Select>,
}

/// A complete `SELECT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct Select {
    /// `WITH` common table expressions, in definition order.
    pub ctes: Vec<Cte>,
    /// `SELECT DISTINCT` was requested. The planner adds a `Distinct` node and
    /// the executor deduplicates output rows.
    pub distinct: bool,
    /// Projected expressions, in order.
    pub projection: Vec<SelectItem>,
    /// The table in the `FROM` clause, absent for `FROM`-less queries.
    pub from: Option<TableRef>,
    /// Explicit joins, left to right.
    pub joins: Vec<Join>,
    /// Optional `WHERE` predicate.
    pub selection: Option<Expr>,
    /// `GROUP BY` expressions.
    pub group_by: Vec<Expr>,
    /// `ORDER BY` keys.
    pub order_by: Vec<OrderBy>,
    /// Optional `HAVING` predicate over grouped rows.
    pub having: Option<Expr>,
    /// Optional row limit.
    pub limit: Option<u64>,
    /// Optional row offset.
    pub offset: Option<u64>,
    /// Set operation combined at the top level of this query block.
    ///
    /// When present, `ctes`, `order_by`, `limit`, and `offset` apply to the
    /// combined result while the branch fields on this node remain empty.
    pub set_op: Option<Box<SetOperation>>,
}

/// One projected expression with an optional alias.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectItem {
    /// The projected expression, possibly [`Expr::Wildcard`].
    pub expr: Expr,
    /// Column alias from `AS alias` or an implicit trailing identifier.
    pub alias: Option<String>,
}

/// A relation in a `FROM` or `JOIN` clause.
#[derive(Debug, Clone, PartialEq)]
pub enum TableRef {
    /// A named table or CTE, with an optional alias.
    Table {
        /// Table or CTE name.
        name: String,
        /// Relation name used for qualification; defaults to the table name.
        alias: Option<String>,
    },
    /// A derived table: a parenthesized subquery with an alias.
    Subquery {
        /// The subquery producing the relation rows.
        query: Box<Select>,
        /// Relation name used for qualification.
        alias: String,
        /// Optional explicit output column names, empty when omitted.
        columns: Vec<String>,
    },
}

impl TableRef {
    /// The written name for a named table; `None` for a derived table.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        match self {
            Self::Table { name, .. } => Some(name.as_str()),
            Self::Subquery { .. } => None,
        }
    }

    /// The explicit alias, if any. Derived tables always carry one.
    #[must_use]
    pub fn alias(&self) -> Option<&str> {
        match self {
            Self::Table { alias, .. } => alias.as_deref(),
            Self::Subquery { alias, .. } => Some(alias.as_str()),
        }
    }
}

/// Supported join types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    /// Rows must match on both sides.
    Inner,
    /// Left rows survive unmatched, with nulls on the right.
    Left,
    /// Right rows survive unmatched, with nulls on the left.
    Right,
    /// Rows from either side survive unmatched, with nulls on the other side.
    Full,
}

impl JoinType {
    /// SQL spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Inner => "INNER",
            Self::Left => "LEFT",
            Self::Right => "RIGHT",
            Self::Full => "FULL",
        }
    }
}

/// An explicit join clause.
#[derive(Debug, Clone, PartialEq)]
pub struct Join {
    /// Kind of join.
    pub join_type: JoinType,
    /// Right hand table.
    pub table: TableRef,
    /// Join condition.
    pub on: Expr,
}

/// Target type of a `CAST` expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CastTarget {
    /// `int64`
    Int64,
    /// `float64`
    Float64,
    /// `decimal`
    Decimal,
    /// `date`
    Date,
    /// `timestamp`
    Timestamp,
    /// `utf8`
    Utf8,
    /// `boolean`
    Boolean,
}

impl CastTarget {
    /// Parses a type name, accepting the same aliases as
    /// [`sqlson_types::DataType::parse`]. `NULL` is not a valid `CAST` target.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        match sqlson_types::DataType::parse(name)? {
            sqlson_types::DataType::Boolean => Some(Self::Boolean),
            sqlson_types::DataType::Int64 => Some(Self::Int64),
            sqlson_types::DataType::Float64 => Some(Self::Float64),
            sqlson_types::DataType::Decimal => Some(Self::Decimal),
            sqlson_types::DataType::Date => Some(Self::Date),
            sqlson_types::DataType::Timestamp => Some(Self::Timestamp),
            sqlson_types::DataType::Utf8 => Some(Self::Utf8),
            sqlson_types::DataType::Null => None,
        }
    }

    /// Canonical name.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Int64 => "int64",
            Self::Float64 => "float64",
            Self::Decimal => "decimal",
            Self::Date => "date",
            Self::Timestamp => "timestamp",
            Self::Utf8 => "utf8",
            Self::Boolean => "boolean",
        }
    }

    /// The value type this target produces.
    #[must_use]
    pub fn data_type(self) -> sqlson_types::DataType {
        match self {
            Self::Int64 => sqlson_types::DataType::Int64,
            Self::Float64 => sqlson_types::DataType::Float64,
            Self::Decimal => sqlson_types::DataType::Decimal,
            Self::Date => sqlson_types::DataType::Date,
            Self::Timestamp => sqlson_types::DataType::Timestamp,
            Self::Utf8 => sqlson_types::DataType::Utf8,
            Self::Boolean => sqlson_types::DataType::Boolean,
        }
    }
}

impl fmt::Display for CastTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Sort direction of one `ORDER BY` key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDirection {
    /// Ascending order, the default.
    Asc,
    /// Descending order.
    Desc,
}

/// One `ORDER BY` key.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderBy {
    /// Key expression, or a one-based output ordinal.
    pub expr: Expr,
    /// Direction.
    pub direction: SortDirection,
}

/// A column reference, optionally qualified by a relation name.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnRef {
    /// Table name or alias, when written as `relation.column`.
    pub relation: Option<String>,
    /// Column name.
    pub name: String,
}

impl fmt::Display for ColumnRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.relation {
            Some(relation) => write!(f, "{relation}.{}", self.name),
            None => f.write_str(&self.name),
        }
    }
}

/// A literal value as written in the query.
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    /// `NULL`
    Null,
    /// `TRUE` or `FALSE`
    Boolean(bool),
    /// Integer literal.
    Int64(i64),
    /// Floating point literal.
    Float64(f64),
    /// Exact decimal literal.
    Decimal(sqlson_types::Decimal),
    /// Calendar date literal (`DATE 'YYYY-MM-DD'`).
    Date(sqlson_types::Date),
    /// Timestamp literal (`TIMESTAMP '...'`).
    Timestamp(sqlson_types::Timestamp),
    /// String literal.
    Utf8(String),
}

impl fmt::Display for Literal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Boolean(value) => write!(f, "{value}"),
            Self::Int64(value) => write!(f, "{value}"),
            Self::Float64(value) => write!(f, "{value}"),
            Self::Decimal(value) => write!(f, "{value}"),
            Self::Date(value) => write!(f, "DATE '{value}'"),
            Self::Timestamp(value) => write!(f, "TIMESTAMP '{value}'"),
            Self::Utf8(value) => write!(f, "'{}'", value.replace('\'', "''")),
        }
    }
}

/// Unary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    /// `-x`
    Negate,
    /// `+x`
    Plus,
    /// `NOT x`
    Not,
}

impl UnaryOp {
    /// SQL spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Negate => "-",
            Self::Plus => "+",
            Self::Not => "NOT ",
        }
    }
}

/// Binary operators, including boolean connectives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    /// `+`
    Add,
    /// `-`
    Subtract,
    /// `*`
    Multiply,
    /// `/`
    Divide,
    /// `%`
    Modulo,
    /// `=`
    Eq,
    /// `<>`
    NotEq,
    /// `<`
    Lt,
    /// `<=`
    LtEq,
    /// `>`
    Gt,
    /// `>=`
    GtEq,
    /// `AND`
    And,
    /// `OR`
    Or,
}

impl BinaryOp {
    /// SQL spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "/",
            Self::Modulo => "%",
            Self::Eq => "=",
            Self::NotEq => "<>",
            Self::Lt => "<",
            Self::LtEq => "<=",
            Self::Gt => ">",
            Self::GtEq => ">=",
            Self::And => "AND",
            Self::Or => "OR",
        }
    }

    /// True for comparison operators, which produce booleans.
    #[must_use]
    pub fn is_comparison(self) -> bool {
        matches!(
            self,
            Self::Eq | Self::NotEq | Self::Lt | Self::LtEq | Self::Gt | Self::GtEq
        )
    }
}

/// An expression node.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// Literal value.
    Literal(Literal),
    /// Column reference.
    Column(ColumnRef),
    /// `*`, only valid as a projection item or inside `count(*)`.
    Wildcard,
    /// Unary operation.
    Unary {
        /// Operator.
        op: UnaryOp,
        /// Operand.
        expr: Box<Expr>,
    },
    /// Binary operation.
    Binary {
        /// Operator.
        op: BinaryOp,
        /// Left operand.
        left: Box<Expr>,
        /// Right operand.
        right: Box<Expr>,
    },
    /// `expr IS [NOT] NULL`.
    IsNull {
        /// Tested expression.
        expr: Box<Expr>,
        /// True for `IS NOT NULL`.
        negated: bool,
    },
    /// `CAST(expr AS type)`.
    Cast {
        /// Expression to convert.
        expr: Box<Expr>,
        /// Requested type.
        target: CastTarget,
    },
    /// Function call. Aggregate names (`count`, `sum`, `avg`, `min`, `max`)
    /// are resolved by the planner.
    Function {
        /// Function name as written.
        name: String,
        /// True when `DISTINCT` precedes the argument list (aggregates only).
        distinct: bool,
        /// Arguments, with [`Expr::Wildcard`] representing `*`.
        args: Vec<Expr>,
        /// Optional `FILTER (WHERE predicate)` clause (aggregates only).
        filter: Option<Box<Expr>>,
    },
    /// `CASE [operand] WHEN ... THEN ... [ELSE ...] END`.
    Case {
        /// Optional operand for simple `CASE operand WHEN value THEN ...`.
        operand: Option<Box<Expr>>,
        /// Ordered `(when, then)` branches.
        when_then: Vec<(Expr, Expr)>,
        /// Optional `ELSE` result expression.
        else_expr: Option<Box<Expr>>,
    },
    /// `expr [NOT] LIKE|ILIKE pattern [ESCAPE escape]`.
    Like {
        /// Tested expression.
        expr: Box<Expr>,
        /// Pattern expression.
        pattern: Box<Expr>,
        /// Optional single-character escape expression.
        escape: Option<Box<Expr>>,
        /// True for `NOT LIKE` / `NOT ILIKE`.
        negated: bool,
        /// True for `ILIKE` / `NOT ILIKE`.
        case_insensitive: bool,
    },
    /// `expr [NOT] BETWEEN low AND high`.
    Between {
        /// Tested expression.
        expr: Box<Expr>,
        /// Lower bound expression.
        low: Box<Expr>,
        /// Upper bound expression.
        high: Box<Expr>,
        /// True for `NOT BETWEEN`.
        negated: bool,
    },
    /// `expr [NOT] IN (expr, ...)`.
    InList {
        /// Left hand expression.
        expr: Box<Expr>,
        /// Candidate expressions.
        list: Vec<Expr>,
        /// True for `NOT IN`.
        negated: bool,
    },
    /// Scalar subquery: `(SELECT ...)`.
    ScalarSubquery {
        /// The subquery query block.
        query: Box<Select>,
    },
    /// `expr [NOT] IN (SELECT ...)`.
    InSubquery {
        /// Left hand expression.
        expr: Box<Expr>,
        /// Subquery producing candidate values.
        query: Box<Select>,
        /// True for `NOT IN`.
        negated: bool,
    },
    /// `EXISTS (SELECT ...)`.
    Exists {
        /// The subquery query block.
        query: Box<Select>,
    },
}

impl Expr {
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

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Literal(literal) => write!(f, "{literal}"),
            Self::Column(column) => write!(f, "{column}"),
            Self::Wildcard => f.write_str("*"),
            Self::Unary { op, expr } => write!(f, "{}{expr}", op.as_str()),
            Self::Binary { op, left, right } => write!(f, "({left} {} {right})", op.as_str()),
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
