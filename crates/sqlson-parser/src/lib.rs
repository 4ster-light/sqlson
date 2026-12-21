//! Recursive-descent SQL parser for sqlson.
//!
//! The grammar covers `WITH` common table expressions, derived tables in
//! `FROM`, joins, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT` and scalar,
//! `IN` and `EXISTS` subqueries in expressions. Set operations and write
//! statements are rejected by the parser.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod ast;

pub use ast::{
    BinaryOp, CastTarget, ColumnRef, Cte, Expr, Join, JoinType, Literal, OrderBy, Select,
    SelectItem, SortDirection, TableRef, UnaryOp,
};

use sqlson_lexer::{Keyword, Token, TokenKind, tokenize};
use sqlson_types::{Error, Location, Result};

/// Parses one SQL statement.
///
/// Trailing whitespace, comments and a semicolon are accepted.
///
/// ```
/// use sqlson_parser::parse_sql;
///
/// let select = parse_sql("SELECT region, sum(amount) FROM sales GROUP BY region").unwrap();
/// assert_eq!(select.from.name(), Some("sales"));
/// assert_eq!(select.projection.len(), 2);
/// ```
pub fn parse_sql(input: &str) -> Result<Select> {
    let tokens = tokenize(input)?;
    let mut parser = Parser::new(tokens);
    let select = parser.parse_select()?;
    parser.consume_punct(&TokenKind::Semicolon);
    if !matches!(parser.current().kind, TokenKind::Eof) {
        return Err(parser.unexpected("end of statement"));
    }
    Ok(select)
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

    fn next_is_keyword(&self, keyword: Keyword) -> bool {
        self.tokens
            .get(self.index + 1)
            .is_some_and(|token| token.is_keyword(keyword))
    }

    fn at_query_start(&self) -> bool {
        self.at_keyword(Keyword::Select) || self.at_keyword(Keyword::With)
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
        self.expect_keyword(Keyword::Select)?;
        let distinct = self.consume_keyword(Keyword::Distinct);

        let mut projection = Vec::new();
        loop {
            projection.push(self.parse_select_item()?);
            if !self.consume_punct(&TokenKind::Comma) {
                break;
            }
        }

        self.expect_keyword(Keyword::From)?;
        let from = self.parse_table_ref()?;

        let mut joins = Vec::new();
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

        let limit = if self.consume_keyword(Keyword::Limit) {
            Some(self.parse_limit()?)
        } else {
            None
        };

        Ok(Select {
            ctes,
            distinct,
            projection,
            from,
            joins,
            selection,
            group_by,
            order_by,
            having,
            limit,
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

    fn parse_limit(&mut self) -> Result<u64> {
        let location = self.current().location;
        match &self.current().kind {
            TokenKind::Number(text) => match text.parse::<u64>() {
                Ok(value) => {
                    self.advance();
                    Ok(value)
                }
                Err(_) => Err(Error::syntax(
                    "LIMIT expects a non-negative integer",
                    location,
                )),
            },
            _ => Err(self.unexpected("a non-negative integer after LIMIT")),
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
                let negated = self.consume_keyword(Keyword::Not);
                self.expect_keyword(Keyword::In)?;
                self.expect_punct(&TokenKind::LParen, "'(' after IN")?;
                if !self.at_query_start() {
                    return Err(Error::syntax(
                        "expected a subquery after IN; value lists are not supported",
                        self.current().location,
                    ));
                }
                let query = self.parse_select()?;
                self.expect_punct(&TokenKind::RParen, "')' after IN subquery")?;
                self.charge_node(location)?;
                expr = Expr::InSubquery {
                    expr: Box::new(expr),
                    query: Box::new(query),
                    negated,
                };
            } else {
                break;
            }
        }
        Ok(expr)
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
                if self.at_query_start() {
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
            TokenKind::Keyword(Keyword::Exists) => {
                self.advance();
                self.expect_punct(&TokenKind::LParen, "'(' after EXISTS")?;
                if !self.at_query_start() {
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
                            "unknown type '{name}' in CAST; use int64, decimal, float64, utf8 or boolean"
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
            TokenKind::Ident(_) | TokenKind::QuotedIdent(_) => self.parse_name_or_function(),
            _ => Err(self.unexpected("an expression")),
        }
    }

    fn parse_name_or_function(&mut self) -> Result<Expr> {
        let name = self.parse_name("a column or function name")?;
        if self.consume_punct(&TokenKind::LParen) {
            let mut args = Vec::new();
            if self.consume_punct(&TokenKind::Star) {
                args.push(Expr::Wildcard);
                self.expect_punct(&TokenKind::RParen, "')'")?;
            } else if self.consume_punct(&TokenKind::RParen) {
                // no arguments
            } else {
                loop {
                    args.push(self.parse_expr()?);
                    if !self.consume_punct(&TokenKind::Comma) {
                        break;
                    }
                }
                self.expect_punct(&TokenKind::RParen, "')'")?;
            }
            return Ok(Expr::Function { name, args });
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
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn parses_a_full_query() {
        let select = parse_sql(
            "SELECT region, SUM(amount) AS total FROM sales s \
             WHERE s.amount > 10 GROUP BY region ORDER BY total DESC LIMIT 5;",
        )
        .unwrap();

        assert_eq!(select.from.name(), Some("sales"));
        assert_eq!(select.from.alias(), Some("s"));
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
    fn reports_missing_from() {
        let error = parse_sql("SELECT 1").unwrap_err();
        assert!(
            error.to_string().contains("expected keyword FROM"),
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
        assert_eq!(select.from.name(), Some("second"));
    }

    #[test]
    fn parses_derived_tables_and_expression_subqueries() {
        let select = parse_sql(
            "SELECT t.a FROM (SELECT a FROM s WHERE a IN (SELECT a FROM s)) AS t(a)
             WHERE EXISTS (SELECT 1 FROM s) AND (SELECT max(a) FROM s) > 1",
        )
        .unwrap();
        assert!(matches!(select.from, TableRef::Subquery { .. }));
        assert_eq!(select.from.alias(), Some("t"));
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
    fn rejects_recursive_ctes_and_in_value_lists() {
        let error = parse_sql("WITH RECURSIVE c AS (SELECT a FROM t) SELECT * FROM c").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("WITH RECURSIVE is not supported"),
            "{error}"
        );
        let error = parse_sql("SELECT a FROM t WHERE a IN (1, 2)").unwrap_err();
        assert!(
            error.to_string().contains("value lists are not supported"),
            "{error}"
        );
        let error = parse_sql("SELECT * FROM (SELECT a FROM t)").unwrap_err();
        assert!(error.to_string().contains("requires an alias"), "{error}");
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
}
