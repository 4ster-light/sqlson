//! Tab completion for SQL keywords, table names and REPL dot commands.

const KEYWORDS: &[&str] = &[
    "ABS",
    "ALL",
    "AND",
    "AS",
    "ASC",
    "AVG",
    "BETWEEN",
    "BY",
    "CASE",
    "CAST",
    "CEIL",
    "COALESCE",
    "CONCAT",
    "COPY",
    "COUNT",
    "DATE",
    "DATE_PART",
    "DATE_TRUNC",
    "DESC",
    "DISTINCT",
    "ELSE",
    "END",
    "ESCAPE",
    "EXCEPT",
    "EXISTS",
    "EXTRACT",
    "FALSE",
    "FILTER",
    "FLOOR",
    "FORMAT",
    "FROM",
    "FULL",
    "GROUP",
    "HAVING",
    "ILIKE",
    "IN",
    "INNER",
    "INTERSECT",
    "IS",
    "JOIN",
    "LEFT",
    "LENGTH",
    "LIKE",
    "LIMIT",
    "LOWER",
    "LTRIM",
    "MAX",
    "MIN",
    "NOT",
    "NULL",
    "NULLIF",
    "OFFSET",
    "ON",
    "OR",
    "ORDER",
    "OUTER",
    "PARQUET",
    "REPLACE",
    "RIGHT",
    "ROUND",
    "RTRIM",
    "SELECT",
    "SUBSTR",
    "SUBSTRING",
    "SUM",
    "THEN",
    "TIMESTAMP",
    "TRIM",
    "TRUE",
    "UNION",
    "UPPER",
    "WHEN",
    "WHERE",
    "WITH",
];

const DOT_COMMANDS: &[&str] = &[
    ".exit", ".explain", ".help", ".mode", ".output", ".quit", ".schema", ".tables",
];

const MODES: &[&str] = &["csv", "json", "table"];

/// Candidate replacements for the token ending at the cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Completion {
    /// Byte offset where the token starts in the completed line.
    pub(crate) start: usize,
    /// Byte offset where the token ends (the cursor).
    pub(crate) end: usize,
    /// Sorted, deduplicated candidates matching the token prefix.
    pub(crate) matches: Vec<String>,
}

impl Completion {
    /// Returns the only match, if there is exactly one.
    pub(crate) fn single(&self) -> Option<&str> {
        match self.matches.as_slice() {
            [single] => Some(single),
            _ => None,
        }
    }

    /// Longest common prefix shared by every match.
    pub(crate) fn common_prefix(&self) -> String {
        let Some(first) = self.matches.first() else {
            return String::new();
        };
        let mut prefix: Vec<char> = first.chars().collect();
        for other in &self.matches[1..] {
            let common = prefix
                .iter()
                .zip(other.chars())
                .take_while(|(left, right)| **left == *right)
                .count();
            prefix.truncate(common);
        }
        prefix.into_iter().collect()
    }
}

/// Completes the trailing token of `line` against keywords, tables and dot
/// commands.
pub(crate) fn complete(line: &str, tables: &[String]) -> Completion {
    let start = token_start(line);
    let end = line.len();
    let token = &line[start..end];
    let before = line[..start].trim();

    let mut candidates: Vec<String> = Vec::new();
    if before == ".mode" {
        candidates.extend(MODES.iter().map(|mode| (*mode).to_string()));
    } else if token.is_empty() {
        return Completion {
            start,
            end,
            matches: Vec::new(),
        };
    } else if before.is_empty() && token.starts_with('.') {
        candidates.extend(DOT_COMMANDS.iter().map(|command| (*command).to_string()));
    } else if !token.starts_with('.') {
        candidates.extend(KEYWORDS.iter().map(|keyword| (*keyword).to_string()));
        candidates.extend(tables.iter().cloned());
    }

    let needle = token.to_ascii_lowercase();
    let mut matches: Vec<String> = candidates
        .into_iter()
        .filter(|candidate| candidate.to_ascii_lowercase().starts_with(&needle))
        .collect();
    matches.sort();
    matches.dedup();

    Completion {
        start,
        end,
        matches,
    }
}

fn token_start(line: &str) -> usize {
    line.char_indices()
        .rev()
        .take_while(|(_, ch)| ch.is_alphanumeric() || *ch == '_' || *ch == '.')
        .last()
        .map_or(line.len(), |(index, _)| index)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn tables(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    #[test]
    fn completes_keywords_case_insensitively() {
        let completion = complete("sel", &[]);
        assert_eq!(completion.single(), Some("SELECT"));
        assert_eq!(completion.start, 0);
        assert_eq!(completion.end, 3);

        let completion = complete("SELECT * FROM sales WHERE h", &tables(&["sales"]));
        assert_eq!(completion.single(), Some("HAVING"));
    }

    #[test]
    fn completes_table_names_after_from_and_join() {
        let tables = tables(&["sales", "regions", "sale_items"]);

        let completion = complete("SELECT * FROM reg", &tables);
        assert_eq!(completion.single(), Some("regions"));
        assert_eq!(completion.start, 14);

        let completion = complete("SELECT * FROM sales JOIN sal", &tables);
        assert_eq!(
            completion.matches,
            ["sale_items", "sales"],
            "both table names should be offered"
        );
        assert_eq!(completion.common_prefix(), "sale");
    }

    #[test]
    fn multiple_matches_share_a_common_prefix() {
        let tables = tables(&["sales", "sale_items"]);
        let completion = complete("SELECT * FROM sale", &tables);
        assert_eq!(completion.matches, ["sale_items", "sales"]);
        assert_eq!(completion.common_prefix(), "sale");

        let completion = complete("SELECT * FROM sal", &tables);
        assert_eq!(completion.common_prefix(), "sale");
    }

    #[test]
    fn completes_dot_commands_and_mode_arguments() {
        let completion = complete(".mo", &[]);
        assert_eq!(completion.single(), Some(".mode"));

        let completion = complete(".mode c", &[]);
        assert_eq!(completion.single(), Some("csv"));

        let completion = complete(".mode ", &[]);
        assert_eq!(completion.matches, ["csv", "json", "table"]);

        let completion = complete(".tables", &[]);
        assert_eq!(completion.single(), Some(".tables"));
    }

    #[test]
    fn empty_token_after_whitespace_has_no_suggestions() {
        let completion = complete("SELECT * FROM ", &tables(&["sales"]));
        assert!(completion.matches.is_empty());
    }
}
