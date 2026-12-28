//! Recursive-descent SQL parser for sqlson.
//!
//! The grammar covers `WITH` common table expressions, derived tables in
//! `FROM`, `FROM`-less `SELECT`, joins, `WHERE`, `GROUP BY`, `HAVING`,
//! set operations (`UNION`, `INTERSECT`, `EXCEPT`), `ORDER BY`, `LIMIT`,
//! `OFFSET`, `CASE`, `LIKE`/`ILIKE`, `BETWEEN`, `IN` value lists and subqueries,
//! scalar/`EXISTS` subqueries, aggregate `DISTINCT` and `FILTER (WHERE ...)`.
//! Write statements are parsed by [`parse_statement`].

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod ast;

pub use ast::{
    BinaryOp, CastTarget, ColumnDefinition, ColumnRef, Copy, CopyDirection, CopyFormat,
    CopyOptions, CopyTarget, CreateTable, CreateTableBody, Cte, Expr, Insert, InsertSource, Join,
    JoinType, Literal, OrderBy, Select, SelectItem, SetOperation, SetOperator, SortDirection,
    Statement, TableRef, UnaryOp,
};

use sqlson_lexer::{Keyword, Token, TokenKind, tokenize};
use sqlson_types::{DataType, Error, Location, Result};

/// Parses one `SELECT` statement.
///
/// Trailing whitespace, comments and a semicolon are accepted. Use
/// [`parse_statement`] for `CREATE`, `INSERT`, `COPY` and `DROP` statements.
///
/// ```
/// use sqlson_parser::parse_sql;
///
/// let select = parse_sql("SELECT region, sum(amount) FROM sales GROUP BY region").unwrap();
/// assert_eq!(select.from.as_ref().and_then(sqlson_parser::TableRef::name), Some("sales"));
/// assert_eq!(select.projection.len(), 2);
/// ```
pub fn parse_sql(input: &str) -> Result<Select> {
    let tokens = tokenize(input)?;
    let mut parser = Parser::new(tokens);
    let select = parser.parse_select()?;
    parser.finish_statement()?;
    Ok(select)
}

/// Parses one SQL statement, including queries and write statements.
///
/// Trailing whitespace, comments and a semicolon are accepted.
///
/// ```
/// use sqlson_parser::{Statement, parse_statement};
///
/// let statement = parse_statement("CREATE TABLE totals AS SELECT region FROM sales").unwrap();
/// assert!(matches!(statement, Statement::CreateTable(_)));
/// ```
pub fn parse_statement(input: &str) -> Result<Statement> {
    let tokens = tokenize(input)?;
    let mut parser = Parser::new(tokens);
    let statement = parser.parse_statement()?;
    parser.finish_statement()?;
    Ok(statement)
}

/// Maximum nesting depth of expression parsing, including parentheses, unary
/// operators, casts and function calls. Bounding recursion here keeps deeply
/// nested user input from overflowing the thread stack.
const MAX_EXPRESSION_DEPTH: usize = 64;

/// Maximum total number of expression nodes per parsed statement.
///
/// This bounds flat operator chains such as `a OR a OR ...` or `1 + 1 + ...`,
/// which build left-nested ASTs without increasing recursion depth while
/// parsing but still produce deeply recursive trees for planning, evaluation
/// and dropping.
const MAX_EXPRESSION_NODES: usize = 1024;

/// Maximum nesting depth of query blocks, including `WITH` bodies, derived
/// tables and expression subqueries.
const MAX_QUERY_DEPTH: usize = 32;

/// Fallback used only if a `Parser` is constructed from an empty token vector.
/// `tokenize` always emits an EOF token, so this is never returned in practice.
const EOF_TOKEN: Token = Token {
    kind: TokenKind::Eof,
    location: Location::new(1, 1),
};

struct Parser {
    tokens: Vec<Token>,
    index: usize,
    expression_depth: usize,
    expression_nodes: usize,
    query_depth: usize,
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Self {
        Self {
            tokens,
            index: 0,
            expression_depth: 0,
            expression_nodes: 0,
            query_depth: 0,
        }
    }

    fn current(&self) -> &Token {
        self.tokens
            .get(self.index)
            .or_else(|| self.tokens.last())
            .unwrap_or(&EOF_TOKEN)
    }

    fn advance(&mut self) -> &Token {
        let index = self.index;
        if self.index + 1 < self.tokens.len() {
            self.index += 1;
        }
        self.tokens
            .get(index)
            .or_else(|| self.tokens.last())
            .unwrap_or(&EOF_TOKEN)
    }

    fn at_keyword(&self, keyword: Keyword) -> bool {
        self.current().is_keyword(keyword)
    }

    fn consume_keyword(&mut self, keyword: Keyword) -> bool {
        if self.at_keyword(keyword) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_keyword(&mut self, keyword: Keyword) -> Result<()> {
        if self.consume_keyword(keyword) {
            Ok(())
        } else {
            Err(self.unexpected(&format!("keyword {}", keyword.as_str())))
        }
    }

    fn at_punct(&self, want: &TokenKind) -> bool {
        &self.current().kind == want
    }

    fn consume_punct(&mut self, want: &TokenKind) -> bool {
        if self.at_punct(want) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_punct(&mut self, want: &TokenKind, description: &str) -> Result<()> {
        if self.consume_punct(want) {
            Ok(())
        } else {
            Err(self.unexpected(description))
        }
    }

    fn unexpected(&self, expected: &str) -> Error {
        Error::syntax(
            format!(
                "expected {expected}, found {}",
                self.current().kind.describe()
            ),
            self.current().location,
        )
    }

    fn parse_name(&mut self, what: &str) -> Result<String> {
        match &self.current().kind {
            TokenKind::Ident(name) | TokenKind::QuotedIdent(name) => {
                let name = name.clone();
                self.advance();
                Ok(name)
            }
            _ => Err(self.unexpected(what)),
        }
    }

    fn is_name(&self) -> bool {
        matches!(
            self.current().kind,
            TokenKind::Ident(_) | TokenKind::QuotedIdent(_)
        )
    }

    fn peek_next(&self) -> &Token {
        self.tokens.get(self.index + 1).unwrap_or(&EOF_TOKEN)
    }

    fn next_is_keyword(&self, keyword: Keyword) -> bool {
        self.peek_next().is_keyword(keyword)
    }

    fn at_ident_ci(&self, expected: &str) -> bool {
        matches!(
            &self.current().kind,
            TokenKind::Ident(name) if name.eq_ignore_ascii_case(expected)
        )
    }

    fn consume_ident_ci(&mut self, expected: &str) -> bool {
        if self.at_ident_ci(expected) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn starts_query(&self) -> bool {
        let mut offset = self.index;
        while matches!(
            self.tokens.get(offset).map(|token| &token.kind),
            Some(TokenKind::LParen)
        ) {
            offset += 1;
        }
        self.tokens.get(offset).is_some_and(|token| {
            token.is_keyword(Keyword::Select) || token.is_keyword(Keyword::With)
        })
    }

    fn at_query_start(&self) -> bool {
        self.at_keyword(Keyword::Select) || self.at_keyword(Keyword::With)
    }

    fn parse_statement(&mut self) -> Result<Statement> {
        if self.at_query_start() {
            Ok(Statement::Select(self.parse_select()?))
        } else if self.at_keyword(Keyword::Create) {
            Ok(Statement::CreateTable(self.parse_create_table()?))
        } else if self.at_keyword(Keyword::Insert) {
            Ok(Statement::Insert(self.parse_insert()?))
        } else if self.at_keyword(Keyword::Copy) {
            Ok(Statement::Copy(self.parse_copy()?))
        } else if self.at_keyword(Keyword::Drop) {
            self.parse_drop_table()
        } else {
            Err(self.unexpected("SELECT, CREATE, INSERT, COPY or DROP"))
        }
    }

    fn finish_statement(&mut self) -> Result<()> {
        self.consume_punct(&TokenKind::Semicolon);
        if !matches!(self.current().kind, TokenKind::Eof) {
            return Err(self.unexpected("end of statement"));
        }
        Ok(())
    }

    fn parse_select(&mut self) -> Result<Select> {
        if self.query_depth >= MAX_QUERY_DEPTH {
            return Err(Error::syntax(
                format!("query nesting exceeds the maximum depth of {MAX_QUERY_DEPTH}"),
                self.current().location,
            ));
        }
        self.query_depth += 1;
        let result = self.parse_select_inner();
        self.query_depth -= 1;
        result
    }

    fn parse_select_inner(&mut self) -> Result<Select> {
        let ctes = if self.consume_keyword(Keyword::With) {
            if self.at_keyword(Keyword::Recursive) {
                return Err(Error::unsupported(
                    "WITH RECURSIVE is not supported".to_string(),
                ));
            }
            self.parse_ctes()?
        } else {
            Vec::new()
        };

        let mut query = self.parse_set_union()?;

        let mut order_by = Vec::new();
        if self.consume_keyword(Keyword::Order) {
            self.expect_keyword(Keyword::By)?;
            loop {
                let expr = self.parse_expr()?;
                let direction = if self.consume_keyword(Keyword::Desc) {
                    SortDirection::Desc
                } else {
                    self.consume_keyword(Keyword::Asc);
                    SortDirection::Asc
                };
                order_by.push(OrderBy { expr, direction });
                if !self.consume_punct(&TokenKind::Comma) {
                    break;
                }
            }
        }

        let mut limit = None;
        let mut offset = None;
        loop {
            if self.consume_keyword(Keyword::Limit) {
                if limit.is_some() {
                    return Err(Error::syntax(
                        "duplicate LIMIT clause",
                        self.current().location,
                    ));
                }
                limit = Some(self.parse_non_negative_u64("LIMIT")?);
            } else if self.consume_keyword(Keyword::Offset) {
                if offset.is_some() {
                    return Err(Error::syntax(
                        "duplicate OFFSET clause",
                        self.current().location,
                    ));
                }
                offset = Some(self.parse_non_negative_u64("OFFSET")?);
            } else {
                break;
            }
        }

        let has_outer_clauses =
            !ctes.is_empty() || !order_by.is_empty() || limit.is_some() || offset.is_some();
        if !has_outer_clauses {
            return Ok(query);
        }

        let inner_has_clauses = !query.ctes.is_empty()
            || !query.order_by.is_empty()
            || query.limit.is_some()
            || query.offset.is_some();
        if query.set_op.is_none() && inner_has_clauses {
            return Ok(Select {
                ctes,
                distinct: false,
                projection: vec![SelectItem {
                    expr: Expr::Wildcard,
                    alias: None,
                }],
                from: Some(TableRef::Subquery {
                    query: Box::new(query),
                    alias: "__subquery".to_string(),
                    columns: Vec::new(),
                }),
                joins: Vec::new(),
                selection: None,
                group_by: Vec::new(),
                order_by,
                having: None,
                limit,
                offset,
                set_op: None,
            });
        }

        query.ctes = ctes;
        query.order_by = order_by;
        query.limit = limit;
        query.offset = offset;
        Ok(query)
    }

    fn parse_set_union(&mut self) -> Result<Select> {
        let mut left = self.parse_set_intersect()?;
        loop {
            let op = if self.consume_keyword(Keyword::Union) {
                SetOperator::Union
            } else if self.consume_keyword(Keyword::Except) {
                SetOperator::Except
            } else {
                break;
            };
            let all = self.parse_set_quantifier();
            let right = self.parse_set_intersect()?;
            left = set_op_select(op, all, left, right);
        }
        Ok(left)
    }

    fn parse_set_intersect(&mut self) -> Result<Select> {
        let mut left = self.parse_select_branch()?;
        while self.consume_keyword(Keyword::Intersect) {
            let all = self.parse_set_quantifier();
            let right = self.parse_select_branch()?;
            left = set_op_select(SetOperator::Intersect, all, left, right);
        }
        Ok(left)
    }

    fn parse_set_quantifier(&mut self) -> bool {
        if self.consume_keyword(Keyword::All) {
            true
        } else {
            self.consume_keyword(Keyword::Distinct);
            false
        }
    }

    fn parse_select_branch(&mut self) -> Result<Select> {
        if self.at_punct(&TokenKind::LParen) && self.starts_query() {
            self.advance();
            let inner = self.parse_select()?;
            self.expect_punct(&TokenKind::RParen, "')' after parenthesized query")?;
            return Ok(inner);
        }

        self.expect_keyword(Keyword::Select)?;
        let distinct = self.consume_keyword(Keyword::Distinct);

        let mut projection = Vec::new();
        loop {
            projection.push(self.parse_select_item()?);
            if !self.consume_punct(&TokenKind::Comma) {
                break;
            }
        }

        let from = if self.consume_keyword(Keyword::From) {
            Some(self.parse_table_ref()?)
        } else {
            None
        };

        let mut joins = Vec::new();
        if from.is_some() {
            loop {
                if self.at_keyword(Keyword::Join)
                    || self.at_keyword(Keyword::Inner)
                    || self.at_keyword(Keyword::Left)
                    || self.at_keyword(Keyword::Right)
                    || self.at_keyword(Keyword::Full)
                {
                    joins.push(self.parse_join()?);
                } else {
                    break;
                }
            }
        }

        let selection = if self.consume_keyword(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };

        let mut group_by = Vec::new();
        if self.consume_keyword(Keyword::Group) {
            self.expect_keyword(Keyword::By)?;
            loop {
                group_by.push(self.parse_expr()?);
                if !self.consume_punct(&TokenKind::Comma) {
                    break;
                }
            }
        }

        let having = if self.consume_keyword(Keyword::Having) {
            Some(self.parse_expr()?)
        } else {
            None
        };

        Ok(Select {
            ctes: Vec::new(),
            distinct,
            projection,
            from,
            joins,
            selection,
            group_by,
            order_by: Vec::new(),
            having,
            limit: None,
            offset: None,
            set_op: None,
        })
    }

    fn parse_ctes(&mut self) -> Result<Vec<Cte>> {
        let mut ctes = Vec::new();
        loop {
            let name = self.parse_name("a CTE name")?;
            let mut columns = Vec::new();
            if self.consume_punct(&TokenKind::LParen) {
                loop {
                    columns.push(self.parse_name("a CTE column name")?);
                    if !self.consume_punct(&TokenKind::Comma) {
                        break;
                    }
                }
                self.expect_punct(&TokenKind::RParen, "')' after CTE column names")?;
            }
            self.expect_keyword(Keyword::As)?;
            self.expect_punct(&TokenKind::LParen, "'(' after AS in a CTE")?;
            let query = self.parse_select()?;
            self.expect_punct(&TokenKind::RParen, "')' after CTE query")?;
            ctes.push(Cte {
                name,
                columns,
                query: Box::new(query),
            });
            if !self.consume_punct(&TokenKind::Comma) {
                break;
            }
        }
        Ok(ctes)
    }

    fn parse_create_table(&mut self) -> Result<CreateTable> {
        self.expect_keyword(Keyword::Create)?;
        self.expect_keyword(Keyword::Table)?;
        let mut if_not_exists = false;
        if self.consume_keyword(Keyword::If) {
            self.expect_keyword(Keyword::Not)?;
            self.expect_keyword(Keyword::Exists)?;
            if_not_exists = true;
        }
        let name = self.parse_name("a table name")?;
        let body = if self.consume_keyword(Keyword::As) {
            CreateTableBody::As(Box::new(self.parse_select()?))
        } else if self.consume_punct(&TokenKind::LParen) {
            let mut columns = Vec::new();
            loop {
                columns.push(self.parse_column_definition()?);
                if !self.consume_punct(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect_punct(&TokenKind::RParen, "')'")?;
            CreateTableBody::Columns(columns)
        } else {
            return Err(self.unexpected("AS or '(' after the table name"));
        };
        Ok(CreateTable {
            name,
            if_not_exists,
            body,
        })
    }

    fn parse_column_definition(&mut self) -> Result<ColumnDefinition> {
        let name = self.parse_name("a column name")?;
        let location = self.current().location;
        let type_name = self.parse_name("a column type")?;
        let data_type = DataType::parse(&type_name).ok_or_else(|| {
            Error::syntax(
                format!(
                    "unknown column type '{type_name}'; use boolean, int64, decimal, float64, date, timestamp or utf8"
                ),
                location,
            )
        })?;
        if data_type == DataType::Null {
            return Err(Error::syntax("NULL is not a valid column type", location));
        }
        let nullable = if self.consume_keyword(Keyword::Not) {
            self.expect_keyword(Keyword::Null)?;
            false
        } else {
            self.consume_keyword(Keyword::Null);
            true
        };
        Ok(ColumnDefinition {
            name,
            data_type,
            nullable,
        })
    }

    fn parse_optional_column_list(&mut self) -> Result<Option<Vec<String>>> {
        if !self.consume_punct(&TokenKind::LParen) {
            return Ok(None);
        }
        let mut columns = Vec::new();
        loop {
            columns.push(self.parse_name("a column name")?);
            if !self.consume_punct(&TokenKind::Comma) {
                break;
            }
        }
        self.expect_punct(&TokenKind::RParen, "')'")?;
        Ok(Some(columns))
    }

    fn parse_insert(&mut self) -> Result<Insert> {
        self.expect_keyword(Keyword::Insert)?;
        self.expect_keyword(Keyword::Into)?;
        let table = self.parse_name("a table name")?;
        let columns = self.parse_optional_column_list()?;
        let source = if self.consume_keyword(Keyword::Values) {
            InsertSource::Values(self.parse_values()?)
        } else if self.at_query_start() {
            InsertSource::Query(Box::new(self.parse_select()?))
        } else {
            return Err(self.unexpected("VALUES or SELECT"));
        };
        Ok(Insert {
            table,
            columns,
            source,
        })
    }

    fn parse_values(&mut self) -> Result<Vec<Vec<Expr>>> {
        let mut rows = Vec::new();
        loop {
            self.expect_punct(&TokenKind::LParen, "'('")?;
            let mut row = Vec::new();
            if !self.consume_punct(&TokenKind::RParen) {
                loop {
                    row.push(self.parse_expr()?);
                    if !self.consume_punct(&TokenKind::Comma) {
                        break;
                    }
                }
                self.expect_punct(&TokenKind::RParen, "')'")?;
            }
            rows.push(row);
            if !self.consume_punct(&TokenKind::Comma) {
                break;
            }
        }
        Ok(rows)
    }

    fn parse_copy(&mut self) -> Result<Copy> {
        self.expect_keyword(Keyword::Copy)?;
        let target = if self.consume_punct(&TokenKind::LParen) {
            let select = self.parse_select()?;
            self.expect_punct(&TokenKind::RParen, "')'")?;
            CopyTarget::Query(Box::new(select))
        } else {
            let name = self.parse_name("a table name")?;
            let columns = self.parse_optional_column_list()?;
            CopyTarget::Table { name, columns }
        };
        let direction = if self.consume_keyword(Keyword::From) {
            CopyDirection::From
        } else if self.consume_keyword(Keyword::To) {
            CopyDirection::To
        } else {
            return Err(self.unexpected("FROM or TO"));
        };
        let location = self.current().location;
        let path = match self.current().kind.clone() {
            TokenKind::String(text) => {
                self.advance();
                text
            }
            _ => return Err(self.unexpected("a file path string")),
        };
        if direction == CopyDirection::From && matches!(target, CopyTarget::Query(_)) {
            return Err(Error::syntax(
                "COPY ... FROM requires a table target; queries are only supported with COPY ... TO",
                location,
            ));
        }
        let (mut options, format_specified, delimiter_specified, header_specified) =
            if self.consume_keyword(Keyword::With) {
                self.parse_copy_options()?
            } else {
                (CopyOptions::default(), None, false, false)
            };
        options.format = format_specified.unwrap_or_else(|| {
            if path_has_parquet_extension(&path) {
                CopyFormat::Parquet
            } else {
                CopyFormat::Csv
            }
        });
        if options.format == CopyFormat::Parquet && (delimiter_specified || header_specified) {
            return Err(Error::syntax(
                "COPY options DELIMITER and HEADER are only valid with FORMAT CSV",
                location,
            ));
        }
        Ok(Copy {
            target,
            direction,
            path,
            options,
        })
    }

    fn parse_copy_options(&mut self) -> Result<(CopyOptions, Option<CopyFormat>, bool, bool)> {
        self.expect_punct(&TokenKind::LParen, "'(' after WITH")?;
        let mut options = CopyOptions::default();
        let mut format_specified = None;
        let mut delimiter_specified = false;
        let mut header_specified = false;
        loop {
            let location = self.current().location;
            let name = self.parse_name("a COPY option name")?;
            match name.to_ascii_lowercase().as_str() {
                "format" => {
                    let value = self.parse_option_word()?;
                    if value.eq_ignore_ascii_case("csv") {
                        format_specified = Some(CopyFormat::Csv);
                    } else if value.eq_ignore_ascii_case("parquet") {
                        format_specified = Some(CopyFormat::Parquet);
                    } else {
                        return Err(Error::syntax(
                            format!("unsupported COPY format '{value}'; use CSV or PARQUET"),
                            location,
                        ));
                    }
                }
                "delimiter" => {
                    let location = self.current().location;
                    let value = self.parse_option_word()?;
                    let bytes = value.as_bytes();
                    if bytes.len() != 1 {
                        return Err(Error::syntax(
                            "COPY delimiter must be a single ASCII character",
                            location,
                        ));
                    }
                    options.delimiter = sqlson_types::validate_csv_delimiter(bytes[0])
                        .map_err(|error| Error::syntax(error.to_string(), location))?;
                    delimiter_specified = true;
                }
                "header" => {
                    let location = self.current().location;
                    options.header = if self.consume_keyword(Keyword::True) {
                        true
                    } else if self.consume_keyword(Keyword::False) {
                        false
                    } else {
                        return Err(Error::syntax("COPY header expects TRUE or FALSE", location));
                    };
                    header_specified = true;
                }
                other => {
                    return Err(Error::syntax(
                        format!(
                            "unsupported COPY option '{other}'; use FORMAT CSV|PARQUET, DELIMITER or HEADER"
                        ),
                        location,
                    ));
                }
            }
            if !self.consume_punct(&TokenKind::Comma) {
                break;
            }
        }
        self.expect_punct(&TokenKind::RParen, "')'")?;
        Ok((
            options,
            format_specified,
            delimiter_specified,
            header_specified,
        ))
    }

    fn parse_option_word(&mut self) -> Result<String> {
        match self.current().kind.clone() {
            TokenKind::Ident(name) | TokenKind::QuotedIdent(name) | TokenKind::String(name) => {
                self.advance();
                Ok(name)
            }
            _ => Err(self.unexpected("an option value")),
        }
    }

    fn parse_drop_table(&mut self) -> Result<Statement> {
        self.expect_keyword(Keyword::Drop)?;
        self.expect_keyword(Keyword::Table)?;
        let mut if_exists = false;
        if self.consume_keyword(Keyword::If) {
            self.expect_keyword(Keyword::Exists)?;
            if_exists = true;
        }
        let name = self.parse_name("a table name")?;
        Ok(Statement::DropTable { name, if_exists })
    }

    fn parse_non_negative_u64(&mut self, clause: &str) -> Result<u64> {
        let location = self.current().location;
        match &self.current().kind {
            TokenKind::Number(text) => match text.parse::<u64>() {
                Ok(value) => {
                    self.advance();
                    Ok(value)
                }
                Err(_) => Err(Error::syntax(
                    format!("{clause} expects a non-negative integer"),
                    location,
                )),
            },
            _ => Err(self.unexpected(&format!("a non-negative integer after {clause}"))),
        }
    }

    fn parse_select_item(&mut self) -> Result<SelectItem> {
        if self.at_punct(&TokenKind::Star) {
            self.advance();
            return Ok(SelectItem {
                expr: Expr::Wildcard,
                alias: None,
            });
        }

        let expr = self.parse_expr()?;
        let alias = if self.consume_keyword(Keyword::As) {
            Some(self.parse_name("an alias after AS")?)
        } else if self.is_name() {
            Some(self.parse_name("an alias")?)
        } else {
            None
        };
        Ok(SelectItem { expr, alias })
    }

    fn parse_table_ref(&mut self) -> Result<TableRef> {
        if self.consume_punct(&TokenKind::LParen) {
            let query = self.parse_select()?;
            self.expect_punct(&TokenKind::RParen, "')' after derived table query")?;
            let alias = if self.consume_keyword(Keyword::As) {
                self.parse_name("an alias after AS")?
            } else if self.is_name() {
                self.parse_name("a derived table alias")?
            } else {
                return Err(Error::syntax(
                    "derived table in FROM requires an alias",
                    self.current().location,
                ));
            };
            let mut columns = Vec::new();
            if self.consume_punct(&TokenKind::LParen) {
                loop {
                    columns.push(self.parse_name("a derived table column name")?);
                    if !self.consume_punct(&TokenKind::Comma) {
                        break;
                    }
                }
                self.expect_punct(&TokenKind::RParen, "')' after derived table column names")?;
            }
            return Ok(TableRef::Subquery {
                query: Box::new(query),
                alias,
                columns,
            });
        }
        let name = self.parse_name("a table name")?;
        let alias = if self.consume_keyword(Keyword::As) {
            Some(self.parse_name("an alias after AS")?)
        } else if self.is_name() {
            Some(self.parse_name("a table alias")?)
        } else {
            None
        };
        Ok(TableRef::Table { name, alias })
    }

    fn parse_join(&mut self) -> Result<Join> {
        let join_type = if self.consume_keyword(Keyword::Inner) {
            self.expect_keyword(Keyword::Join)?;
            JoinType::Inner
        } else if self.consume_keyword(Keyword::Left) {
            self.consume_keyword(Keyword::Outer);
            self.expect_keyword(Keyword::Join)?;
            JoinType::Left
        } else if self.consume_keyword(Keyword::Right) {
            self.consume_keyword(Keyword::Outer);
            self.expect_keyword(Keyword::Join)?;
            JoinType::Right
        } else if self.consume_keyword(Keyword::Full) {
            self.consume_keyword(Keyword::Outer);
            self.expect_keyword(Keyword::Join)?;
            JoinType::Full
        } else {
            self.expect_keyword(Keyword::Join)?;
            JoinType::Inner
        };
        let table = self.parse_table_ref()?;
        self.expect_keyword(Keyword::On)?;
        let on = self.parse_expr()?;
        Ok(Join {
            join_type,
            table,
            on,
        })
    }

    fn parse_expr(&mut self) -> Result<Expr> {
        self.with_expression_depth(Self::parse_or)
    }

    fn with_expression_depth<F>(&mut self, parse: F) -> Result<Expr>
    where
        F: FnOnce(&mut Self) -> Result<Expr>,
    {
        if self.expression_depth >= MAX_EXPRESSION_DEPTH {
            return Err(Error::syntax(
                format!("expression nesting exceeds the maximum depth of {MAX_EXPRESSION_DEPTH}"),
                self.current().location,
            ));
        }
        self.expression_depth += 1;
        let result = parse(self);
        self.expression_depth -= 1;
        result
    }

    fn charge_node(&mut self, location: Location) -> Result<()> {
        self.expression_nodes += 1;
        if self.expression_nodes > MAX_EXPRESSION_NODES {
            return Err(Error::syntax(
                format!("expression exceeds the maximum size of {MAX_EXPRESSION_NODES} nodes"),
                location,
            ));
        }
        Ok(())
    }

    fn binary(
        &mut self,
        op: BinaryOp,
        left: Expr,
        right: Expr,
        location: Location,
    ) -> Result<Expr> {
        self.charge_node(location)?;
        Ok(binary(op, left, right))
    }

    fn parse_or(&mut self) -> Result<Expr> {
        let mut expr = self.parse_and()?;
        loop {
            let location = self.current().location;
            if !self.consume_keyword(Keyword::Or) {
                break;
            }
            let right = self.parse_and()?;
            expr = self.binary(BinaryOp::Or, expr, right, location)?;
        }
        Ok(expr)
    }

    fn parse_and(&mut self) -> Result<Expr> {
        let mut expr = self.parse_not()?;
        loop {
            let location = self.current().location;
            if !self.consume_keyword(Keyword::And) {
                break;
            }
            let right = self.parse_not()?;
            expr = self.binary(BinaryOp::And, expr, right, location)?;
        }
        Ok(expr)
    }

    fn parse_not(&mut self) -> Result<Expr> {
        let location = self.current().location;
        if self.consume_keyword(Keyword::Not) {
            self.charge_node(location)?;
            let expr = self.with_expression_depth(Self::parse_not)?;
            return Ok(Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(expr),
            });
        }
        self.parse_comparison()
    }

    fn parse_comparison(&mut self) -> Result<Expr> {
        let mut expr = self.parse_additive()?;
        loop {
            let location = self.current().location;
            let op = match self.current().kind {
                TokenKind::Eq => Some(BinaryOp::Eq),
                TokenKind::NotEq => Some(BinaryOp::NotEq),
                TokenKind::Lt => Some(BinaryOp::Lt),
                TokenKind::LtEq => Some(BinaryOp::LtEq),
                TokenKind::Gt => Some(BinaryOp::Gt),
                TokenKind::GtEq => Some(BinaryOp::GtEq),
                _ => None,
            };
            if let Some(op) = op {
                self.advance();
                let right = self.parse_additive()?;
                expr = self.binary(op, expr, right, location)?;
            } else if self.consume_keyword(Keyword::Is) {
                self.charge_node(location)?;
                let negated = self.consume_keyword(Keyword::Not);
                self.expect_keyword(Keyword::Null)?;
                expr = Expr::IsNull {
                    expr: Box::new(expr),
                    negated,
                };
            } else if self.at_keyword(Keyword::In)
                || (self.at_keyword(Keyword::Not) && self.next_is_keyword(Keyword::In))
            {
                expr = self.parse_in_expr(expr, location)?;
            } else if self.at_keyword(Keyword::Between)
                || (self.at_keyword(Keyword::Not) && self.next_is_keyword(Keyword::Between))
            {
                expr = self.parse_between_expr(expr, location)?;
            } else if self.at_keyword(Keyword::Like)
                || self.at_keyword(Keyword::Ilike)
                || (self.at_keyword(Keyword::Not)
                    && (self.next_is_keyword(Keyword::Like)
                        || self.next_is_keyword(Keyword::Ilike)))
            {
                expr = self.parse_like_expr(expr, location)?;
            } else {
                break;
            }
        }
        Ok(expr)
    }

    fn parse_in_expr(&mut self, expr: Expr, location: Location) -> Result<Expr> {
        let negated = self.consume_keyword(Keyword::Not);
        self.expect_keyword(Keyword::In)?;
        self.expect_punct(&TokenKind::LParen, "'(' after IN")?;
        if self.starts_query() {
            let query = self.parse_select()?;
            self.expect_punct(&TokenKind::RParen, "')' after IN subquery")?;
            self.charge_node(location)?;
            return Ok(Expr::InSubquery {
                expr: Box::new(expr),
                query: Box::new(query),
                negated,
            });
        }
        if self.at_punct(&TokenKind::RParen) {
            return Err(Error::syntax(
                "IN value list cannot be empty",
                self.current().location,
            ));
        }
        let mut list = Vec::new();
        loop {
            list.push(self.parse_expr()?);
            if !self.consume_punct(&TokenKind::Comma) {
                break;
            }
        }
        self.expect_punct(&TokenKind::RParen, "')' after IN value list")?;
        self.charge_node(location)?;
        Ok(Expr::InList {
            expr: Box::new(expr),
            list,
            negated,
        })
    }

    fn parse_between_expr(&mut self, expr: Expr, location: Location) -> Result<Expr> {
        let negated = self.consume_keyword(Keyword::Not);
        self.expect_keyword(Keyword::Between)?;
        // Parse bounds with parse_additive so AND separates low and high.
        let low = self.parse_additive()?;
        self.expect_keyword(Keyword::And)?;
        let high = self.parse_additive()?;
        self.charge_node(location)?;
        Ok(Expr::Between {
            expr: Box::new(expr),
            low: Box::new(low),
            high: Box::new(high),
            negated,
        })
    }

    fn parse_like_expr(&mut self, expr: Expr, location: Location) -> Result<Expr> {
        let negated = self.consume_keyword(Keyword::Not);
        let case_insensitive = if self.consume_keyword(Keyword::Ilike) {
            true
        } else {
            self.expect_keyword(Keyword::Like)?;
            false
        };
        let pattern = self.parse_additive()?;
        let escape = if self.consume_ident_ci("ESCAPE") {
            Some(Box::new(self.parse_additive()?))
        } else {
            None
        };
        self.charge_node(location)?;
        Ok(Expr::Like {
            expr: Box::new(expr),
            pattern: Box::new(pattern),
            escape,
            negated,
            case_insensitive,
        })
    }

    fn parse_additive(&mut self) -> Result<Expr> {
        let mut expr = self.parse_multiplicative()?;
        loop {
            let location = self.current().location;
            let op = if self.consume_punct(&TokenKind::Plus) {
                Some(BinaryOp::Add)
            } else if self.consume_punct(&TokenKind::Minus) {
                Some(BinaryOp::Subtract)
            } else {
                None
            };
            let Some(op) = op else { break };
            let right = self.parse_multiplicative()?;
            expr = self.binary(op, expr, right, location)?;
        }
        Ok(expr)
    }

    fn parse_multiplicative(&mut self) -> Result<Expr> {
        let mut expr = self.parse_unary()?;
        loop {
            let location = self.current().location;
            let op = if self.consume_punct(&TokenKind::Star) {
                Some(BinaryOp::Multiply)
            } else if self.consume_punct(&TokenKind::Slash) {
                Some(BinaryOp::Divide)
            } else if self.consume_punct(&TokenKind::Percent) {
                Some(BinaryOp::Modulo)
            } else {
                None
            };
            let Some(op) = op else { break };
            let right = self.parse_unary()?;
            expr = self.binary(op, expr, right, location)?;
        }
        Ok(expr)
    }

    fn parse_unary(&mut self) -> Result<Expr> {
        let location = self.current().location;
        let op = if self.consume_punct(&TokenKind::Minus) {
            Some(UnaryOp::Negate)
        } else if self.consume_punct(&TokenKind::Plus) {
            Some(UnaryOp::Plus)
        } else {
            None
        };
        if let Some(op) = op {
            self.charge_node(location)?;
            let expr = self.with_expression_depth(Self::parse_unary)?;
            return Ok(Expr::Unary {
                op,
                expr: Box::new(expr),
            });
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Expr> {
        let location = self.current().location;
        self.charge_node(location)?;
        match self.current().kind.clone() {
            TokenKind::Number(text) => {
                self.advance();
                if text.contains(['e', 'E']) {
                    text.parse::<f64>()
                        .map(|value| Expr::Literal(Literal::Float64(value)))
                        .map_err(|_| Error::syntax("malformed numeric literal", location))
                } else if text.contains('.') {
                    match sqlson_types::Decimal::parse(&text) {
                        Ok(value) => Ok(Expr::Literal(Literal::Decimal(value))),
                        Err(_) => text
                            .parse::<f64>()
                            .map(|value| Expr::Literal(Literal::Float64(value)))
                            .map_err(|_| Error::syntax("malformed numeric literal", location)),
                    }
                } else {
                    text.parse::<i64>()
                        .map(|value| Expr::Literal(Literal::Int64(value)))
                        .map_err(|_| Error::syntax("integer literal is out of range", location))
                }
            }
            TokenKind::String(text) => {
                self.advance();
                Ok(Expr::Literal(Literal::Utf8(text)))
            }
            TokenKind::Keyword(Keyword::Null) => {
                self.advance();
                Ok(Expr::Literal(Literal::Null))
            }
            TokenKind::Keyword(Keyword::True) => {
                self.advance();
                Ok(Expr::Literal(Literal::Boolean(true)))
            }
            TokenKind::Keyword(Keyword::False) => {
                self.advance();
                Ok(Expr::Literal(Literal::Boolean(false)))
            }
            TokenKind::Star => {
                self.advance();
                Ok(Expr::Wildcard)
            }
            TokenKind::LParen => {
                self.advance();
                if self.starts_query() {
                    let query = self.parse_select()?;
                    self.expect_punct(&TokenKind::RParen, "')' after subquery")?;
                    return Ok(Expr::ScalarSubquery {
                        query: Box::new(query),
                    });
                }
                let expr = self.parse_expr()?;
                self.expect_punct(&TokenKind::RParen, "')'")?;
                Ok(expr)
            }
            TokenKind::Keyword(Keyword::Case) => {
                self.advance();
                self.with_expression_depth(Self::parse_case)
            }
            TokenKind::Keyword(Keyword::Exists) => {
                self.advance();
                self.expect_punct(&TokenKind::LParen, "'(' after EXISTS")?;
                if !self.starts_query() {
                    return Err(Error::syntax(
                        "expected a subquery after EXISTS",
                        self.current().location,
                    ));
                }
                let query = self.parse_select()?;
                self.expect_punct(&TokenKind::RParen, "')' after EXISTS subquery")?;
                Ok(Expr::Exists {
                    query: Box::new(query),
                })
            }
            TokenKind::Keyword(Keyword::Cast) => {
                self.advance();
                self.expect_punct(&TokenKind::LParen, "'(' after CAST")?;
                let expr = self.parse_expr()?;
                self.expect_keyword(Keyword::As)?;
                let name = self.parse_name("a type name after AS")?;
                let target = CastTarget::parse(&name).ok_or_else(|| {
                    Error::syntax(
                        format!(
                            "unknown type '{name}' in CAST; use int64, decimal, float64, date, timestamp, utf8 or boolean"
                        ),
                        location,
                    )
                })?;
                self.expect_punct(&TokenKind::RParen, "')'")?;
                Ok(Expr::Cast {
                    expr: Box::new(expr),
                    target,
                })
            }
            TokenKind::Ident(_)
                if self.at_ident_ci("DATE")
                    && matches!(self.peek_next().kind, TokenKind::String(_)) =>
            {
                self.advance();
                let text = match self.current().kind.clone() {
                    TokenKind::String(text) => text,
                    _ => unreachable!("checked above"),
                };
                self.advance();
                let date = sqlson_types::Date::parse(&text)
                    .map_err(|error| Error::syntax(error.to_string(), location))?;
                Ok(Expr::Literal(Literal::Date(date)))
            }
            TokenKind::Ident(_)
                if self.at_ident_ci("TIMESTAMP")
                    && matches!(self.peek_next().kind, TokenKind::String(_)) =>
            {
                self.advance();
                let text = match self.current().kind.clone() {
                    TokenKind::String(text) => text,
                    _ => unreachable!("checked above"),
                };
                self.advance();
                let ts = sqlson_types::Timestamp::parse(&text)
                    .map_err(|error| Error::syntax(error.to_string(), location))?;
                Ok(Expr::Literal(Literal::Timestamp(ts)))
            }
            TokenKind::Ident(_) | TokenKind::QuotedIdent(_) => self.parse_name_or_function(),
            _ => Err(self.unexpected("an expression")),
        }
    }

    fn parse_case(&mut self) -> Result<Expr> {
        if self.at_keyword(Keyword::End) {
            return Err(self.unexpected("at least one WHEN branch in CASE"));
        }
        let operand = if !self.at_keyword(Keyword::When) {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        let mut when_then = Vec::new();
        while self.consume_keyword(Keyword::When) {
            let when = self.parse_expr()?;
            self.expect_keyword(Keyword::Then)?;
            let then = self.parse_expr()?;
            when_then.push((when, then));
        }
        if when_then.is_empty() {
            return Err(self.unexpected("at least one WHEN branch in CASE"));
        }
        let else_expr = if self.consume_keyword(Keyword::Else) {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        self.expect_keyword(Keyword::End)?;
        Ok(Expr::Case {
            operand,
            when_then,
            else_expr,
        })
    }

    fn parse_name_or_function(&mut self) -> Result<Expr> {
        let name = self.parse_name("a column or function name")?;
        if self.consume_punct(&TokenKind::LParen) {
            return self.parse_function_call(name);
        }

        if self.consume_punct(&TokenKind::Dot) {
            let column = self.parse_name("a column name after '.'")?;
            return Ok(Expr::Column(ColumnRef {
                relation: Some(name),
                name: column,
            }));
        }

        Ok(Expr::Column(ColumnRef {
            relation: None,
            name,
        }))
    }

    fn parse_function_call(&mut self, name: String) -> Result<Expr> {
        if name.eq_ignore_ascii_case("extract")
            && matches!(
                self.current().kind,
                TokenKind::Ident(_) | TokenKind::QuotedIdent(_)
            )
            && self.next_is_keyword(Keyword::From)
        {
            return self.parse_extract_from(name);
        }
        let mut distinct = false;
        let mut args = Vec::new();
        if self.consume_punct(&TokenKind::Star) {
            args.push(Expr::Wildcard);
            self.expect_punct(&TokenKind::RParen, "')'")?;
        } else if self.consume_punct(&TokenKind::RParen) {
            // no arguments
        } else {
            distinct = self.consume_keyword(Keyword::Distinct);
            loop {
                args.push(self.parse_expr()?);
                if !self.consume_punct(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect_punct(&TokenKind::RParen, "')'")?;
        }
        let filter = self.parse_optional_filter()?;
        Ok(Expr::Function {
            name,
            distinct,
            args,
            filter,
        })
    }

    fn parse_extract_from(&mut self, name: String) -> Result<Expr> {
        let field = self.parse_name("an extract field")?;
        self.expect_keyword(Keyword::From)?;
        let target = self.parse_expr()?;
        self.expect_punct(&TokenKind::RParen, "')' after EXTRACT")?;
        Ok(Expr::Function {
            name,
            distinct: false,
            args: vec![Expr::Literal(Literal::Utf8(field)), target],
            filter: None,
        })
    }

    fn parse_optional_filter(&mut self) -> Result<Option<Box<Expr>>> {
        if self.at_ident_ci("FILTER") && matches!(self.peek_next().kind, TokenKind::LParen) {
            self.advance();
            self.expect_punct(&TokenKind::LParen, "'(' after FILTER")?;
            self.expect_keyword(Keyword::Where)?;
            let predicate = self.parse_expr()?;
            self.expect_punct(&TokenKind::RParen, "')' after FILTER predicate")?;
            Ok(Some(Box::new(predicate)))
        } else {
            Ok(None)
        }
    }
}

fn set_op_select(op: SetOperator, all: bool, left: Select, right: Select) -> Select {
    Select {
        ctes: Vec::new(),
        distinct: false,
        projection: Vec::new(),
        from: None,
        joins: Vec::new(),
        selection: None,
        group_by: Vec::new(),
        order_by: Vec::new(),
        having: None,
        limit: None,
        offset: None,
        set_op: Some(Box::new(SetOperation {
            op,
            all,
            left: Box::new(left),
            right: Box::new(right),
        })),
    }
}

fn path_has_parquet_extension(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.ends_with(".parquet") && lower.len() > ".parquet".len()
}

fn binary(op: BinaryOp, left: Expr, right: Expr) -> Expr {
    Expr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn parses_a_full_query() {
        let select = parse_sql(
            "SELECT region, SUM(amount) AS total FROM sales s \
             WHERE s.amount > 10 GROUP BY region ORDER BY total DESC LIMIT 5;",
        )
        .unwrap();

        assert_eq!(select.from.as_ref().and_then(TableRef::name), Some("sales"));
        assert_eq!(select.from.as_ref().and_then(TableRef::alias), Some("s"));
        assert_eq!(select.projection.len(), 2);
        assert_eq!(select.projection[1].alias.as_deref(), Some("total"));
        assert!(select.selection.is_some());
        assert_eq!(select.group_by.len(), 1);
        assert_eq!(select.order_by.len(), 1);
        assert_eq!(select.order_by[0].direction, SortDirection::Desc);
        assert_eq!(select.limit, Some(5));
    }

    #[test]
    fn boolean_precedence_is_and_before_or() {
        let select = parse_sql("SELECT a FROM t WHERE x OR y AND z").unwrap();
        let selection = select.selection.unwrap();
        match selection {
            Expr::Binary { op, right, .. } => {
                assert_eq!(op, BinaryOp::Or);
                assert!(matches!(
                    *right,
                    Expr::Binary {
                        op: BinaryOp::And,
                        ..
                    }
                ));
            }
            other => panic!("unexpected selection {other}"),
        }
    }

    #[test]
    fn not_binds_looser_than_comparison() {
        let select = parse_sql("SELECT a FROM t WHERE NOT x = 1").unwrap();
        assert!(matches!(
            select.selection,
            Some(Expr::Unary {
                op: UnaryOp::Not,
                ..
            })
        ));
    }

    #[test]
    fn parses_count_star_and_join() {
        let select = parse_sql(
            "SELECT count(*), r.name FROM sales s LEFT JOIN regions r ON s.region = r.code",
        )
        .unwrap();
        assert_eq!(select.joins.len(), 1);
        assert_eq!(select.joins[0].join_type, JoinType::Left);
        assert!(matches!(
            select.projection[0].expr,
            Expr::Function { ref args, .. } if args == &vec![Expr::Wildcard]
        ));
    }

    #[test]
    fn parses_star_projection() {
        let select = parse_sql("SELECT * FROM sales").unwrap();
        assert_eq!(select.projection[0].expr, Expr::Wildcard);
    }

    #[test]
    fn parses_fromless_and_reports_dangling_from() {
        let select = parse_sql("SELECT 1").unwrap();
        assert!(select.from.is_none());
        let error = parse_sql("SELECT 1 FROM").unwrap_err();
        assert!(
            error.to_string().contains("expected a table name"),
            "{error}"
        );
    }

    #[test]
    fn rejects_a_second_statement() {
        let error = parse_sql("SELECT a FROM t; SELECT b FROM t").unwrap_err();
        assert!(error.to_string().contains("end of statement"), "{error}");
    }

    #[test]
    fn parses_right_and_full_outer_joins() {
        let select = parse_sql("SELECT a FROM t RIGHT OUTER JOIN u ON t.a = u.a").unwrap();
        assert_eq!(select.joins[0].join_type, JoinType::Right);
        let select = parse_sql("SELECT a FROM t FULL JOIN u ON t.a = u.a").unwrap();
        assert_eq!(select.joins[0].join_type, JoinType::Full);
    }

    #[test]
    fn parses_cast_and_having() {
        let select = parse_sql(
            "SELECT CAST(amount AS int64) FROM sales GROUP BY region \
             HAVING sum(amount) > 5 ORDER BY 1 LIMIT 2",
        )
        .unwrap();
        assert_eq!(
            select.projection[0].expr,
            Expr::Cast {
                expr: Box::new(Expr::Column(ColumnRef {
                    relation: None,
                    name: "amount".to_string()
                })),
                target: CastTarget::Int64,
            }
        );
        assert!(select.having.is_some());
    }

    #[test]
    fn parses_decimal_literals_and_casts() {
        let select = parse_sql("SELECT 1.25, 1e3, CAST(a AS decimal) FROM t").unwrap();
        assert!(matches!(
            &select.projection[0].expr,
            Expr::Literal(Literal::Decimal(value))
                if *value == sqlson_types::Decimal::parse("1.25").unwrap()
        ));
        assert!(matches!(
            select.projection[1].expr,
            Expr::Literal(Literal::Float64(_))
        ));
        assert_eq!(
            select.projection[2].expr,
            Expr::Cast {
                expr: Box::new(Expr::Column(ColumnRef {
                    relation: None,
                    name: "a".to_string(),
                })),
                target: CastTarget::Decimal,
            }
        );
        assert_eq!(CastTarget::Decimal.as_str(), "decimal");
        assert_eq!(
            CastTarget::Decimal.data_type(),
            sqlson_types::DataType::Decimal
        );
        assert_eq!(CastTarget::parse("numeric"), Some(CastTarget::Decimal));

        let select = parse_sql("SELECT CAST(a AS numeric) FROM t").unwrap();
        assert_eq!(
            select.projection[0].expr,
            Expr::Cast {
                expr: Box::new(Expr::Column(ColumnRef {
                    relation: None,
                    name: "a".to_string(),
                })),
                target: CastTarget::Decimal,
            }
        );
    }

    #[test]
    fn rejects_unknown_cast_types() {
        let error = parse_sql("SELECT CAST(a AS uuid) FROM t").unwrap_err();
        assert!(error.to_string().contains("unknown type 'uuid'"), "{error}");
    }

    #[test]
    fn rejects_deeply_nested_parentheses() {
        let depth = MAX_EXPRESSION_DEPTH + 5;
        let sql = format!("SELECT {}a{} FROM t", "(".repeat(depth), ")".repeat(depth));
        let error = parse_sql(&sql).unwrap_err();
        assert!(error.to_string().contains("maximum depth"), "{error}");
    }

    #[test]
    fn rejects_deeply_nested_unary_operators() {
        let depth = MAX_EXPRESSION_DEPTH + 5;
        let sql = format!("SELECT {}a FROM t", "NOT ".repeat(depth));
        let error = parse_sql(&sql).unwrap_err();
        assert!(error.to_string().contains("maximum depth"), "{error}");
    }

    #[test]
    fn rejects_deeply_nested_casts() {
        let depth = MAX_EXPRESSION_DEPTH + 5;
        let sql = format!(
            "SELECT {}a{} FROM t",
            "CAST(".repeat(depth),
            " AS int64)".repeat(depth)
        );
        let error = parse_sql(&sql).unwrap_err();
        assert!(error.to_string().contains("maximum depth"), "{error}");
    }

    #[test]
    fn rejects_deeply_nested_function_calls() {
        let depth = MAX_EXPRESSION_DEPTH + 5;
        let sql = format!(
            "SELECT {}a{} FROM t",
            "lower(".repeat(depth),
            ")".repeat(depth)
        );
        let error = parse_sql(&sql).unwrap_err();
        assert!(error.to_string().contains("maximum depth"), "{error}");
    }

    #[test]
    fn rejects_deeply_nested_unary_minus() {
        let depth = MAX_EXPRESSION_DEPTH + 5;
        let sql = format!("SELECT {}a FROM t", "- ".repeat(depth));
        let error = parse_sql(&sql).unwrap_err();
        assert!(error.to_string().contains("maximum depth"), "{error}");
    }

    #[test]
    fn rejects_long_flat_binary_chains() {
        let terms = MAX_EXPRESSION_NODES + 10;
        let sql = format!("SELECT 1{} FROM t", " + 1".repeat(terms));
        let error = parse_sql(&sql).unwrap_err();
        assert!(error.to_string().contains("maximum size"), "{error}");

        let sql = format!("SELECT a{} FROM t", " OR a".repeat(terms));
        let error = parse_sql(&sql).unwrap_err();
        assert!(error.to_string().contains("maximum size"), "{error}");
    }

    #[test]
    fn parses_ctes_with_optional_column_lists() {
        let select = parse_sql(
            "WITH first AS (SELECT a FROM t), second(x, y) AS (SELECT a, b FROM t)
             SELECT x FROM second",
        )
        .unwrap();
        assert_eq!(select.ctes.len(), 2);
        assert_eq!(select.ctes[0].name, "first");
        assert!(select.ctes[0].columns.is_empty());
        assert_eq!(select.ctes[1].name, "second");
        assert_eq!(select.ctes[1].columns, vec!["x", "y"]);
        assert_eq!(
            select.from.as_ref().and_then(TableRef::name),
            Some("second")
        );
    }

    #[test]
    fn parses_derived_tables_and_expression_subqueries() {
        let select = parse_sql(
            "SELECT t.a FROM (SELECT a FROM s WHERE a IN (SELECT a FROM s)) AS t(a)
             WHERE EXISTS (SELECT 1 FROM s) AND (SELECT max(a) FROM s) > 1",
        )
        .unwrap();
        assert!(matches!(select.from, Some(TableRef::Subquery { .. })));
        assert_eq!(select.from.as_ref().and_then(TableRef::alias), Some("t"));
        let selection = select.selection.unwrap();
        assert!(matches!(
            selection,
            Expr::Binary {
                op: BinaryOp::And,
                ..
            }
        ));
    }

    #[test]
    fn rejects_recursive_ctes_and_empty_in_lists() {
        let error = parse_sql("WITH RECURSIVE c AS (SELECT a FROM t) SELECT * FROM c").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("WITH RECURSIVE is not supported"),
            "{error}"
        );
        let error = parse_sql("SELECT a FROM t WHERE a IN ()").unwrap_err();
        assert!(error.to_string().contains("cannot be empty"), "{error}");
        let error = parse_sql("SELECT * FROM (SELECT a FROM t)").unwrap_err();
        assert!(error.to_string().contains("requires an alias"), "{error}");
    }

    #[test]
    fn parses_case_like_between_and_in_list() {
        let select = parse_sql(
            "SELECT CASE WHEN a > 0 THEN 1 ELSE 0 END,
                    CASE b WHEN 'x' THEN 1 END
             FROM t
             WHERE a BETWEEN 1 + 0 AND 10
               AND a NOT IN (2, 3)
               AND b ILIKE '%ab\\_%' ESCAPE '\\'
               AND b NOT LIKE 'z%'",
        )
        .unwrap();
        assert!(matches!(
            select.projection[0].expr,
            Expr::Case {
                operand: None,
                else_expr: Some(_),
                ..
            }
        ));
        assert!(matches!(
            select.projection[1].expr,
            Expr::Case {
                operand: Some(_),
                else_expr: None,
                ..
            }
        ));
        assert!(matches!(
            select.selection,
            Some(Expr::Binary {
                op: BinaryOp::And,
                ..
            })
        ));

        let error = parse_sql("SELECT CASE END FROM t").unwrap_err();
        assert!(error.to_string().contains("WHEN"), "{error}");
    }

    #[test]
    fn parses_fromless_offset_set_ops_and_aggregate_modifiers() {
        let fromless = parse_sql("SELECT 1 + 2").unwrap();
        assert!(fromless.from.is_none());

        let offset_first = parse_sql("SELECT a FROM t OFFSET 5 LIMIT 3").unwrap();
        assert_eq!(offset_first.limit, Some(3));
        assert_eq!(offset_first.offset, Some(5));

        let limit_first = parse_sql("SELECT a FROM t LIMIT 3 OFFSET 5").unwrap();
        assert_eq!(limit_first.limit, Some(3));
        assert_eq!(limit_first.offset, Some(5));

        // INTERSECT binds tighter than UNION.
        let set_op = parse_sql(
            "SELECT 1 UNION SELECT 2 INTERSECT SELECT 3 EXCEPT ALL SELECT 4 ORDER BY 1 LIMIT 2 OFFSET 1",
        )
        .unwrap();
        assert_eq!(set_op.limit, Some(2));
        assert_eq!(set_op.offset, Some(1));
        assert_eq!(set_op.order_by.len(), 1);
        let root = set_op.set_op.unwrap();
        assert_eq!(root.op, SetOperator::Except);
        assert!(root.all);
        let left_union = root.left.set_op.unwrap();
        assert_eq!(left_union.op, SetOperator::Union);
        assert!(!left_union.all);
        let right_intersect = left_union.right.set_op.unwrap();
        assert_eq!(right_intersect.op, SetOperator::Intersect);
        assert!(!right_intersect.all);

        let agg =
            parse_sql("SELECT count(DISTINCT a) FILTER (WHERE b > 0) AS filter FROM t").unwrap();
        assert!(matches!(
            &agg.projection[0].expr,
            Expr::Function {
                name,
                distinct: true,
                filter: Some(_),
                ..
            } if name == "count"
        ));
        assert_eq!(agg.projection[0].alias.as_deref(), Some("filter"));

        // Contextual identifier filter still works as a column name.
        assert!(parse_sql("SELECT filter, escape FROM t").is_ok());

        // Parenthesized query branches with inner LIMIT/OFFSET.
        let parens =
            parse_sql("(SELECT a FROM t LIMIT 2) UNION ALL (SELECT a FROM u LIMIT 3)").unwrap();
        assert!(parens.set_op.is_some());

        // Duplicate LIMIT rejected.
        assert!(parse_sql("SELECT a FROM t LIMIT 1 LIMIT 2").is_err());
    }

    #[test]
    fn parses_temporal_literals_extract_casts_and_unquoted_columns() {
        let select = parse_sql(
            "SELECT DATE '2024-02-29',
                    TIMESTAMP '2024-02-29T12:34:56.5Z',
                    EXTRACT(year FROM ts),
                    CAST(date AS timestamp),
                    timestamp
             FROM events",
        )
        .unwrap();
        assert!(matches!(
            select.projection[0].expr,
            Expr::Literal(Literal::Date(_))
        ));
        assert!(matches!(
            select.projection[1].expr,
            Expr::Literal(Literal::Timestamp(_))
        ));
        assert!(matches!(
            &select.projection[2].expr,
            Expr::Function { name, args, .. }
                if name.eq_ignore_ascii_case("extract") && args.len() == 2
        ));
        assert!(matches!(
            select.projection[3].expr,
            Expr::Cast {
                target: CastTarget::Timestamp,
                ..
            }
        ));
        assert!(matches!(
            &select.projection[4].expr,
            Expr::Column(column) if column.name == "timestamp"
        ));
    }

    #[test]
    fn rejects_deeply_nested_subqueries() {
        let mut sql = "SELECT 1 FROM t".to_string();
        for _ in 0..MAX_QUERY_DEPTH + 2 {
            sql = format!("SELECT ({sql}) FROM t");
        }
        let error = parse_sql(&sql).unwrap_err();
        assert!(error.to_string().contains("query nesting"), "{error}");
    }

    #[test]
    fn accepts_reasonable_expression_nesting() {
        let depth = MAX_EXPRESSION_DEPTH / 2;
        let sql = format!("SELECT {}a{} FROM t", "(".repeat(depth), ")".repeat(depth));
        assert!(parse_sql(&sql).is_ok());
    }

    #[test]
    fn parses_create_table_as_and_columns() {
        let statement =
            parse_statement("CREATE TABLE IF NOT EXISTS totals AS SELECT region FROM sales")
                .unwrap();
        match statement {
            Statement::CreateTable(create) => {
                assert_eq!(create.name, "totals");
                assert!(create.if_not_exists);
                assert!(matches!(create.body, CreateTableBody::As(_)));
            }
            other => panic!("unexpected statement {other:?}"),
        }

        let statement =
            parse_statement("CREATE TABLE t (id int64 NOT NULL, name utf8 NULL, ok boolean)")
                .unwrap();
        match statement {
            Statement::CreateTable(create) => match create.body {
                CreateTableBody::Columns(columns) => {
                    assert_eq!(columns.len(), 3);
                    assert_eq!(columns[0].data_type, DataType::Int64);
                    assert!(!columns[0].nullable);
                    assert_eq!(columns[1].data_type, DataType::Utf8);
                    assert!(columns[1].nullable);
                }
                other => panic!("unexpected body {other:?}"),
            },
            other => panic!("unexpected statement {other:?}"),
        }
    }

    #[test]
    fn parses_insert_values_and_select() {
        let statement =
            parse_statement("INSERT INTO t (a, b) VALUES (1, 'x'), (1 + 2, upper('y'))").unwrap();
        match statement {
            Statement::Insert(insert) => {
                assert_eq!(insert.table, "t");
                assert_eq!(insert.columns, Some(vec!["a".to_string(), "b".to_string()]));
                match insert.source {
                    InsertSource::Values(rows) => {
                        assert_eq!(rows.len(), 2);
                        assert_eq!(rows[0].len(), 2);
                    }
                    other => panic!("unexpected insert source {other:?}"),
                }
            }
            other => panic!("unexpected statement {other:?}"),
        }

        let statement = parse_statement("INSERT INTO t SELECT * FROM sales").unwrap();
        assert!(matches!(
            statement,
            Statement::Insert(Insert {
                source: InsertSource::Query(_),
                ..
            })
        ));
    }

    #[test]
    fn parses_copy_directions_and_options() {
        let statement = parse_statement(
            "COPY sales (region, amount) FROM 'in.csv'              WITH (FORMAT CSV, DELIMITER ';', HEADER false)",
        )
        .unwrap();
        match statement {
            Statement::Copy(copy) => {
                assert_eq!(copy.direction, CopyDirection::From);
                assert_eq!(copy.path, "in.csv");
                assert_eq!(copy.options.delimiter, b';');
                assert!(!copy.options.header);
                assert!(matches!(
                    copy.target,
                    CopyTarget::Table {
                        ref name,
                        columns: Some(_)
                    } if name == "sales"
                ));
            }
            other => panic!("unexpected statement {other:?}"),
        }

        let statement = parse_statement("COPY (SELECT * FROM sales) TO 'out.csv'").unwrap();
        assert!(matches!(
            statement,
            Statement::Copy(Copy {
                direction: CopyDirection::To,
                target: CopyTarget::Query(_),
                ..
            })
        ));

        let error = parse_statement("COPY (SELECT * FROM sales) FROM 'in.csv'").unwrap_err();
        assert!(error.to_string().contains("COPY ... FROM"), "{error}");

        let statement = parse_statement("COPY sales FROM 'in.csv' WITH (FORMAT PARQUET)").unwrap();
        assert!(matches!(
            statement,
            Statement::Copy(Copy {
                options: CopyOptions {
                    format: CopyFormat::Parquet,
                    ..
                },
                ..
            })
        ));

        let inferred = parse_statement("COPY sales TO 'out.parquet'").unwrap();
        assert!(matches!(
            inferred,
            Statement::Copy(Copy {
                direction: CopyDirection::To,
                options: CopyOptions {
                    format: CopyFormat::Parquet,
                    ..
                },
                ..
            })
        ));

        let error =
            parse_statement("COPY sales FROM 'in.parquet' WITH (DELIMITER ';')").unwrap_err();
        assert!(error.to_string().contains("FORMAT CSV"), "{error}");

        let error = parse_statement("COPY sales TO 'out.bin' WITH (FORMAT PARQUET, HEADER true)")
            .unwrap_err();
        assert!(error.to_string().contains("FORMAT CSV"), "{error}");

        let error = parse_statement("COPY sales FROM 'in.csv' WITH (FORMAT AVRO)").unwrap_err();
        assert!(
            error.to_string().contains("unsupported COPY format"),
            "{error}"
        );
    }

    #[test]
    fn parses_drop_table() {
        let statement = parse_statement("DROP TABLE IF EXISTS gone;").unwrap();
        assert!(matches!(
            statement,
            Statement::DropTable {
                ref name,
                if_exists: true
            } if name == "gone"
        ));
    }
}
