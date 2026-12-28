//! Hand-written SQL lexer for sqlson.
//!
//! The lexer turns query text into a flat token vector and is intentionally
//! small: identifiers, quoted identifiers, string and number literals, a fixed
//! keyword set, punctuation and comparison operators. The parser owns all
//! grammar decisions.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

use std::fmt::Write as _;

use sqlson_types::{Error, Location, Result};

/// Keywords recognised by the lexer.
///
/// Keywords are case-insensitive. Aggregate names such as `count` or `sum` are
/// not keywords; they are ordinary identifiers followed by a parenthesis.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keyword {
    /// `SELECT`
    Select,
    /// `WITH`
    With,
    /// `RECURSIVE`
    Recursive,
    /// `DISTINCT`
    Distinct,
    /// `FROM`
    From,
    /// `WHERE`
    Where,
    /// `IN`
    In,
    /// `EXISTS`
    Exists,
    /// `GROUP`
    Group,
    /// `BY`
    By,
    /// `ORDER`
    Order,
    /// `LIMIT`
    Limit,
    /// `OFFSET`
    Offset,
    /// `ALL`
    All,
    /// `BETWEEN`
    Between,
    /// `CASE`
    Case,
    /// `WHEN`
    When,
    /// `THEN`
    Then,
    /// `ELSE`
    Else,
    /// `END`
    End,
    /// `LIKE`
    Like,
    /// `ILIKE`
    Ilike,
    /// `UNION`
    Union,
    /// `INTERSECT`
    Intersect,
    /// `EXCEPT`
    Except,
    /// `AS`
    As,
    /// `AND`
    And,
    /// `OR`
    Or,
    /// `NOT`
    Not,
    /// `NULL`
    Null,
    /// `TRUE`
    True,
    /// `FALSE`
    False,
    /// `ASC`
    Asc,
    /// `DESC`
    Desc,
    /// `JOIN`
    Join,
    /// `INNER`
    Inner,
    /// `LEFT`
    Left,
    /// `RIGHT`
    Right,
    /// `FULL`
    Full,
    /// `OUTER`
    Outer,
    /// `ON`
    On,
    /// `IS`
    Is,
    /// `CAST`
    Cast,
    /// `HAVING`
    Having,
    /// `CREATE`
    Create,
    /// `TABLE`
    Table,
    /// `IF`
    If,
    /// `INSERT`
    Insert,
    /// `INTO`
    Into,
    /// `VALUES`
    Values,
    /// `COPY`
    Copy,
    /// `TO`
    To,
    /// `DROP`
    Drop,
}

impl Keyword {
    /// Parses a keyword, ignoring ASCII case.
    #[must_use]
    pub fn parse(identifier: &str) -> Option<Self> {
        let keyword = match identifier.to_ascii_uppercase().as_str() {
            "SELECT" => Self::Select,
            "WITH" => Self::With,
            "RECURSIVE" => Self::Recursive,
            "DISTINCT" => Self::Distinct,
            "FROM" => Self::From,
            "WHERE" => Self::Where,
            "IN" => Self::In,
            "EXISTS" => Self::Exists,
            "GROUP" => Self::Group,
            "BY" => Self::By,
            "ORDER" => Self::Order,
            "LIMIT" => Self::Limit,
            "OFFSET" => Self::Offset,
            "ALL" => Self::All,
            "BETWEEN" => Self::Between,
            "CASE" => Self::Case,
            "WHEN" => Self::When,
            "THEN" => Self::Then,
            "ELSE" => Self::Else,
            "END" => Self::End,
            "LIKE" => Self::Like,
            "ILIKE" => Self::Ilike,
            "UNION" => Self::Union,
            "INTERSECT" => Self::Intersect,
            "EXCEPT" => Self::Except,
            "AS" => Self::As,
            "AND" => Self::And,
            "OR" => Self::Or,
            "NOT" => Self::Not,
            "NULL" => Self::Null,
            "TRUE" => Self::True,
            "FALSE" => Self::False,
            "ASC" => Self::Asc,
            "DESC" => Self::Desc,
            "JOIN" => Self::Join,
            "INNER" => Self::Inner,
            "LEFT" => Self::Left,
            "RIGHT" => Self::Right,
            "FULL" => Self::Full,
            "OUTER" => Self::Outer,
            "ON" => Self::On,
            "IS" => Self::Is,
            "CAST" => Self::Cast,
            "HAVING" => Self::Having,
            "CREATE" => Self::Create,
            "TABLE" => Self::Table,
            "IF" => Self::If,
            "INSERT" => Self::Insert,
            "INTO" => Self::Into,
            "VALUES" => Self::Values,
            "COPY" => Self::Copy,
            "TO" => Self::To,
            "DROP" => Self::Drop,
            _ => return None,
        };
        Some(keyword)
    }

    /// The canonical spelling of this keyword.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::With => "WITH",
            Self::Recursive => "RECURSIVE",
            Self::Distinct => "DISTINCT",
            Self::From => "FROM",
            Self::Where => "WHERE",
            Self::In => "IN",
            Self::Exists => "EXISTS",
            Self::Group => "GROUP",
            Self::By => "BY",
            Self::Order => "ORDER",
            Self::Limit => "LIMIT",
            Self::Offset => "OFFSET",
            Self::All => "ALL",
            Self::Between => "BETWEEN",
            Self::Case => "CASE",
            Self::When => "WHEN",
            Self::Then => "THEN",
            Self::Else => "ELSE",
            Self::End => "END",
            Self::Like => "LIKE",
            Self::Ilike => "ILIKE",
            Self::Union => "UNION",
            Self::Intersect => "INTERSECT",
            Self::Except => "EXCEPT",
            Self::As => "AS",
            Self::And => "AND",
            Self::Or => "OR",
            Self::Not => "NOT",
            Self::Null => "NULL",
            Self::True => "TRUE",
            Self::False => "FALSE",
            Self::Asc => "ASC",
            Self::Desc => "DESC",
            Self::Join => "JOIN",
            Self::Inner => "INNER",
            Self::Left => "LEFT",
            Self::Right => "RIGHT",
            Self::Full => "FULL",
            Self::Outer => "OUTER",
            Self::On => "ON",
            Self::Is => "IS",
            Self::Cast => "CAST",
            Self::Having => "HAVING",
            Self::Create => "CREATE",
            Self::Table => "TABLE",
            Self::If => "IF",
            Self::Insert => "INSERT",
            Self::Into => "INTO",
            Self::Values => "VALUES",
            Self::Copy => "COPY",
            Self::To => "TO",
            Self::Drop => "DROP",
        }
    }
}

/// A token kind with its payload, if any.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenKind {
    /// Bare identifier.
    Ident(String),
    /// Double-quoted identifier, which may contain spaces and keywords.
    QuotedIdent(String),
    /// Numeric literal in its original text form.
    Number(String),
    /// Single-quoted string literal with escapes already resolved.
    String(String),
    /// Reserved keyword.
    Keyword(Keyword),
    /// `,`
    Comma,
    /// `.`
    Dot,
    /// `*`
    Star,
    /// `(`
    LParen,
    /// `)`
    RParen,
    /// `+`
    Plus,
    /// `-`
    Minus,
    /// `/`
    Slash,
    /// `%`
    Percent,
    /// `=`
    Eq,
    /// `<>` or `!=`
    NotEq,
    /// `<`
    Lt,
    /// `<=`
    LtEq,
    /// `>`
    Gt,
    /// `>=`
    GtEq,
    /// `;`
    Semicolon,
    /// End of input.
    Eof,
}

impl TokenKind {
    /// Human readable description used in parser error messages.
    #[must_use]
    pub fn describe(&self) -> String {
        let mut description = String::new();
        match self {
            Self::Ident(name) => {
                let _ = write!(description, "identifier '{name}'");
            }
            Self::QuotedIdent(name) => {
                let _ = write!(description, "identifier \"{name}\"");
            }
            Self::Number(text) => {
                let _ = write!(description, "number {text}");
            }
            Self::String(text) => {
                let _ = write!(description, "string '{text}'");
            }
            Self::Keyword(keyword) => {
                let _ = write!(description, "keyword {}", keyword.as_str());
            }
            Self::Comma => description.push_str("','"),
            Self::Dot => description.push_str("'.'"),
            Self::Star => description.push_str("'*'"),
            Self::LParen => description.push_str("'('"),
            Self::RParen => description.push_str("')'"),
            Self::Plus => description.push_str("'+'"),
            Self::Minus => description.push_str("'-'"),
            Self::Slash => description.push_str("'/'"),
            Self::Percent => description.push_str("'%'"),
            Self::Eq => description.push_str("'='"),
            Self::NotEq => description.push_str("'<>'"),
            Self::Lt => description.push_str("'<'"),
            Self::LtEq => description.push_str("'<='"),
            Self::Gt => description.push_str("'>'"),
            Self::GtEq => description.push_str("'>='"),
            Self::Semicolon => description.push_str("';'"),
            Self::Eof => description.push_str("end of input"),
        }
        description
    }
}

/// A token together with its source position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    /// What the token is.
    pub kind: TokenKind,
    /// One-based line and column of the first character.
    pub location: Location,
}

impl Token {
    /// True when this token is the given keyword.
    #[must_use]
    pub fn is_keyword(&self, keyword: Keyword) -> bool {
        matches!(self.kind, TokenKind::Keyword(found) if found == keyword)
    }
}

/// Maximum SQL input size in bytes accepted by [`tokenize`].
pub const MAX_SQL_BYTES: usize = 1024 * 1024;

/// Maximum number of tokens emitted by [`tokenize`] for one statement.
pub const MAX_TOKENS: usize = 65_536;

/// Tokenizes a complete query.
///
/// ```
/// use sqlson_lexer::{tokenize, Keyword, TokenKind};
///
/// let tokens = tokenize("select 1 -- trailing comment").unwrap();
/// assert!(matches!(tokens[0].kind, TokenKind::Keyword(Keyword::Select)));
/// ```
pub fn tokenize(input: &str) -> Result<Vec<Token>> {
    if input.len() > MAX_SQL_BYTES {
        return Err(Error::syntax(
            format!("SQL input exceeds maximum length of {MAX_SQL_BYTES} bytes"),
            Location::new(1, 1),
        ));
    }
    Lexer::new(input).run()
}

struct Lexer<'a> {
    chars: std::iter::Peekable<std::str::Chars<'a>>,
    line: usize,
    column: usize,
}

impl<'a> Lexer<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            chars: input.chars().peekable(),
            line: 1,
            column: 1,
        }
    }

    fn location(&self) -> Location {
        Location::new(self.line, self.column)
    }

    fn peek(&mut self) -> Option<char> {
        self.chars.peek().copied()
    }

    fn peek_second(&mut self) -> Option<char> {
        let mut clone = self.chars.clone();
        clone.next();
        clone.next()
    }

    fn bump(&mut self) -> Option<char> {
        let character = self.chars.next()?;
        if character == '\n' {
            self.line += 1;
            self.column = 1;
        } else {
            self.column += 1;
        }
        Some(character)
    }

    fn run(mut self) -> Result<Vec<Token>> {
        let mut tokens = Vec::new();
        loop {
            if tokens.len() >= MAX_TOKENS {
                return Err(Error::syntax(
                    format!("SQL input exceeds maximum token limit of {MAX_TOKENS}"),
                    self.location(),
                ));
            }
            self.skip_trivia()?;
            let location = self.location();
            let Some(character) = self.bump() else {
                tokens.push(Token {
                    kind: TokenKind::Eof,
                    location,
                });
                return Ok(tokens);
            };
            let kind = match character {
                ',' => TokenKind::Comma,
                '.' => TokenKind::Dot,
                '*' => TokenKind::Star,
                '(' => TokenKind::LParen,
                ')' => TokenKind::RParen,
                '+' => TokenKind::Plus,
                '-' => TokenKind::Minus,
                '/' => TokenKind::Slash,
                '%' => TokenKind::Percent,
                ';' => TokenKind::Semicolon,
                '=' => TokenKind::Eq,
                '<' => match self.peek() {
                    Some('=') => {
                        self.bump();
                        TokenKind::LtEq
                    }
                    Some('>') => {
                        self.bump();
                        TokenKind::NotEq
                    }
                    _ => TokenKind::Lt,
                },
                '>' => match self.peek() {
                    Some('=') => {
                        self.bump();
                        TokenKind::GtEq
                    }
                    _ => TokenKind::Gt,
                },
                '!' => {
                    if self.peek() == Some('=') {
                        self.bump();
                        TokenKind::NotEq
                    } else {
                        return Err(Error::syntax("unexpected character '!'", location));
                    }
                }
                '\'' => TokenKind::String(self.read_quoted('\'', location)?),
                '"' => TokenKind::QuotedIdent(self.read_quoted('"', location)?),
                character if character.is_ascii_digit() => {
                    TokenKind::Number(self.read_number(character, location)?)
                }
                character if is_ident_start(character) => {
                    let ident = self.read_ident(character);
                    match Keyword::parse(&ident) {
                        Some(keyword) => TokenKind::Keyword(keyword),
                        None => TokenKind::Ident(ident),
                    }
                }
                character => {
                    return Err(Error::syntax(
                        format!("unexpected character '{character}'"),
                        location,
                    ));
                }
            };
            tokens.push(Token { kind, location });
        }
    }

    fn skip_trivia(&mut self) -> Result<()> {
        loop {
            match self.peek() {
                Some(character) if character.is_whitespace() => {
                    self.bump();
                }
                Some('-') if self.peek_second() == Some('-') => {
                    while let Some(character) = self.bump() {
                        if character == '\n' {
                            break;
                        }
                    }
                }
                Some('/') if self.peek_second() == Some('*') => {
                    let start = self.location();
                    self.bump();
                    self.bump();
                    let mut closed = false;
                    while let Some(character) = self.bump() {
                        if character == '*' && self.peek() == Some('/') {
                            self.bump();
                            closed = true;
                            break;
                        }
                    }
                    if !closed {
                        return Err(Error::syntax("unterminated block comment", start));
                    }
                }
                _ => return Ok(()),
            }
        }
    }

    fn read_ident(&mut self, first: char) -> String {
        let mut ident = String::from(first);
        while let Some(character) = self.peek() {
            if is_ident_continue(character) {
                ident.push(character);
                self.bump();
            } else {
                break;
            }
        }
        ident
    }

    fn read_number(&mut self, first: char, location: Location) -> Result<String> {
        let mut text = String::from(first);
        while let Some(character) = self.peek() {
            if character.is_ascii_digit() {
                text.push(character);
                self.bump();
            } else {
                break;
            }
        }
        if self.peek() == Some('.') && self.peek_second().is_some_and(|c| c.is_ascii_digit()) {
            text.push('.');
            self.bump();
            while let Some(character) = self.peek() {
                if character.is_ascii_digit() {
                    text.push(character);
                    self.bump();
                } else {
                    break;
                }
            }
        }
        if matches!(self.peek(), Some('e' | 'E')) {
            text.push('e');
            self.bump();
            if matches!(self.peek(), Some('+' | '-')) {
                if let Some(sign) = self.bump() {
                    text.push(sign);
                }
            }
            let mut digits = 0;
            while let Some(character) = self.peek() {
                if character.is_ascii_digit() {
                    text.push(character);
                    self.bump();
                    digits += 1;
                } else {
                    break;
                }
            }
            if digits == 0 {
                return Err(Error::syntax("malformed numeric literal", location));
            }
        }
        Ok(text)
    }

    fn read_quoted(&mut self, quote: char, location: Location) -> Result<String> {
        let mut text = String::new();
        loop {
            match self.bump() {
                None => {
                    return Err(Error::syntax(
                        format!(
                            "unterminated {} literal",
                            if quote == '\'' {
                                "string"
                            } else {
                                "quoted identifier"
                            }
                        ),
                        location,
                    ));
                }
                Some(character) if character == quote => {
                    if self.peek() == Some(quote) {
                        self.bump();
                        text.push(quote);
                    } else {
                        return Ok(text);
                    }
                }
                Some(character) => text.push(character),
            }
        }
    }
}

fn is_ident_start(character: char) -> bool {
    character.is_ascii_alphabetic() || character == '_'
}

fn is_ident_continue(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn tokenizes_a_select() {
        let tokens = tokenize("SELECT region, SUM(amount) FROM sales WHERE amount > 10;").unwrap();
        let kinds: Vec<&TokenKind> = tokens.iter().map(|token| &token.kind).collect();
        assert!(matches!(kinds[0], TokenKind::Keyword(Keyword::Select)));
        assert!(matches!(kinds[1], TokenKind::Ident(name) if name == "region"));
        assert!(matches!(kinds[2], TokenKind::Comma));
        assert!(matches!(kinds[4], TokenKind::LParen));
        assert!(matches!(kinds[7], TokenKind::Keyword(Keyword::From)));
        assert!(matches!(kinds[9], TokenKind::Keyword(Keyword::Where)));
        assert!(matches!(kinds[11], TokenKind::Gt));
        assert!(matches!(kinds[12], TokenKind::Number(number) if number == "10"));
        assert!(matches!(kinds[13], TokenKind::Semicolon));
        assert!(matches!(kinds[14], TokenKind::Eof));
    }

    #[test]
    fn keywords_are_case_insensitive() {
        let tokens = tokenize("sElEcT").unwrap();
        assert!(matches!(
            tokens[0].kind,
            TokenKind::Keyword(Keyword::Select)
        ));
    }

    #[test]
    fn resolves_escapes_and_quoted_identifiers() {
        let tokens = tokenize(r#"SELECT 'it''s', "odd name""#).unwrap();
        assert!(matches!(&tokens[1].kind, TokenKind::String(text) if text == "it's"));
        assert!(matches!(&tokens[3].kind, TokenKind::QuotedIdent(text) if text == "odd name"));
    }

    #[test]
    fn tracks_locations_across_lines() {
        let tokens = tokenize("SELECT\n  nope").unwrap();
        assert_eq!(tokens[1].location, Location::new(2, 3));
    }

    #[test]
    fn reports_unterminated_string() {
        let error = tokenize("SELECT 'oops").unwrap_err();
        let message = error.to_string();
        assert!(message.contains("unterminated string"), "{message}");
    }

    #[test]
    fn skips_comments() {
        let tokens = tokenize("SELECT /* a */ 1 -- b\n").unwrap();
        assert_eq!(tokens.len(), 3);
    }

    #[test]
    fn tokenizes_expression_and_set_op_keywords() {
        let tokens = tokenize(
            "ALL BETWEEN CASE WHEN THEN ELSE END LIKE ILIKE OFFSET UNION INTERSECT EXCEPT filter escape",
        )
        .unwrap();
        let expected = [
            Keyword::All,
            Keyword::Between,
            Keyword::Case,
            Keyword::When,
            Keyword::Then,
            Keyword::Else,
            Keyword::End,
            Keyword::Like,
            Keyword::Ilike,
            Keyword::Offset,
            Keyword::Union,
            Keyword::Intersect,
            Keyword::Except,
        ];
        for (index, keyword) in expected.iter().enumerate() {
            assert_eq!(tokens[index].kind, TokenKind::Keyword(*keyword));
            assert_eq!(
                keyword.as_str(),
                Keyword::parse(keyword.as_str()).unwrap().as_str()
            );
        }
        // FILTER and ESCAPE stay contextual identifiers.
        assert!(matches!(&tokens[13].kind, TokenKind::Ident(name) if name == "filter"));
        assert!(matches!(&tokens[14].kind, TokenKind::Ident(name) if name == "escape"));
    }
}
