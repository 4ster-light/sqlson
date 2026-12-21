//! Relation schemas and name resolution.

use std::collections::{HashMap, HashSet};
use std::fmt;

use crate::error::{Error, Result};
use crate::value::DataType;

/// One column of a relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    /// Table name or alias this field belongs to, when known.
    pub relation: Option<String>,
    /// Column name inside the relation.
    pub name: String,
    /// Type of every value in the column.
    pub data_type: DataType,
    /// Whether the column may contain nulls.
    pub nullable: bool,
}

impl Field {
    /// Builds an unqualified field.
    pub fn new(name: impl Into<String>, data_type: DataType, nullable: bool) -> Self {
        Self {
            relation: None,
            name: name.into(),
            data_type,
            nullable,
        }
    }

    /// Builds a field qualified by its relation name or alias.
    pub fn qualified(
        relation: impl Into<String>,
        name: impl Into<String>,
        data_type: DataType,
        nullable: bool,
    ) -> Self {
        Self {
            relation: Some(relation.into()),
            name: name.into(),
            data_type,
            nullable,
        }
    }

    /// Sets or replaces the relation name.
    #[must_use]
    pub fn with_relation(mut self, relation: impl Into<String>) -> Self {
        self.relation = Some(relation.into());
        self
    }

    /// Sets the nullability flag.
    #[must_use]
    pub fn with_nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }

    /// `relation.name` when the relation is known, otherwise just `name`.
    #[must_use]
    pub fn qualified_name(&self) -> String {
        match &self.relation {
            Some(relation) => format!("{relation}.{}", self.name),
            None => self.name.clone(),
        }
    }
}

impl fmt::Display for Field {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.qualified_name(), self.data_type)?;
        if self.nullable {
            f.write_str(" null")?;
        }
        Ok(())
    }
}

/// An ordered list of fields.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Schema {
    fields: Vec<Field>,
}

impl Schema {
    /// Builds a schema from fields.
    #[must_use]
    pub fn new(fields: Vec<Field>) -> Self {
        Self { fields }
    }

    /// An empty schema.
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// The fields in order.
    #[must_use]
    pub fn fields(&self) -> &[Field] {
        &self.fields
    }

    /// Number of columns.
    #[must_use]
    pub fn len(&self) -> usize {
        self.fields.len()
    }

    /// True when the schema has no columns.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// Field at `index`, if it exists.
    #[must_use]
    pub fn field(&self, index: usize) -> Option<&Field> {
        self.fields.get(index)
    }

    /// Resolves a column reference to its position.
    ///
    /// When `relation` is `None` the name is matched across all relations, and
    /// an ambiguous reference is an error. The error message lists the
    /// available columns, which makes typos in a REPL self-correcting.
    pub fn index_of(&self, relation: Option<&str>, name: &str) -> Result<usize> {
        let matches: Vec<usize> = self
            .fields
            .iter()
            .enumerate()
            .filter(|(_, field)| {
                field.name == name
                    && relation.is_none_or(|wanted| field.relation.as_deref() == Some(wanted))
            })
            .map(|(index, _)| index)
            .collect();

        match matches.as_slice() {
            [index] => Ok(*index),
            [] => Err(Error::semantic(format!(
                "unknown column '{}'; available columns: {}",
                qualified_display(relation, name),
                self.available_columns()
            ))),
            _ => Err(Error::semantic(format!(
                "ambiguous column '{name}'; use a qualified name such as {}",
                matches
                    .iter()
                    .filter_map(|index| self.fields.get(*index))
                    .map(Field::qualified_name)
                    .collect::<Vec<_>>()
                    .join(" or ")
            ))),
        }
    }

    /// Bare column names, qualified only where the bare name would be
    /// ambiguous. Suitable for result headers.
    ///
    /// Headers are always unique: if repeated names remain after
    /// qualification (for example from `SELECT region, region` or duplicate
    /// aliases), later occurrences get a `_2`, `_3`, ... suffix. This keeps
    /// table, CSV and JSON output addressable without dropping columns.
    #[must_use]
    pub fn headers(&self) -> Vec<String> {
        let mut seen: HashMap<&str, usize> = HashMap::new();
        for field in &self.fields {
            *seen.entry(field.name.as_str()).or_default() += 1;
        }
        let mut used = HashSet::new();
        let mut headers = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            let base = if seen.get(field.name.as_str()).copied().unwrap_or_default() > 1 {
                field.qualified_name()
            } else {
                field.name.clone()
            };
            let mut candidate = base.clone();
            let mut suffix = 2usize;
            while used.contains(&candidate) {
                candidate = format!("{base}_{suffix}");
                suffix += 1;
            }
            used.insert(candidate.clone());
            headers.push(candidate);
        }
        headers
    }

    /// Concatenates two schemas, as a join does.
    #[must_use]
    pub fn concat(&self, other: &Self) -> Self {
        let mut fields = self.fields.clone();
        fields.extend(other.fields.iter().cloned());
        Self::new(fields)
    }

    /// Keeps only the fields at `indices`, in the given order.
    pub fn project(&self, indices: &[usize]) -> Result<Self> {
        let mut fields = Vec::with_capacity(indices.len());
        for index in indices {
            let field = self.field(*index).ok_or_else(|| {
                Error::Internal(format!(
                    "column index {index} is out of bounds for the schema"
                ))
            })?;
            fields.push(field.clone());
        }
        Ok(Self::new(fields))
    }

    /// Marks every field nullable, as the null-supplying side of an outer join
    /// requires.
    #[must_use]
    pub fn nullable_all(&self) -> Self {
        Self::new(
            self.fields
                .iter()
                .map(|field| field.clone().with_nullable(true))
                .collect(),
        )
    }

    fn available_columns(&self) -> String {
        if self.fields.is_empty() {
            "none".to_string()
        } else {
            self.fields
                .iter()
                .map(Field::qualified_name)
                .collect::<Vec<_>>()
                .join(", ")
        }
    }
}

fn qualified_display(relation: Option<&str>, name: &str) -> String {
    match relation {
        Some(relation) => format!("{relation}.{name}"),
        None => name.to_string(),
    }
}

impl fmt::Display for Schema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, field) in self.fields.iter().enumerate() {
            if index > 0 {
                f.write_str("\n")?;
            }
            write!(f, "{field}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn sales_schema() -> Schema {
        Schema::new(vec![
            Field::qualified("sales", "region", DataType::Utf8, false),
            Field::qualified("sales", "amount", DataType::Float64, false),
        ])
    }

    #[test]
    fn resolves_bare_and_qualified_names() {
        let schema = sales_schema();
        assert_eq!(schema.index_of(None, "region").unwrap(), 0);
        assert_eq!(schema.index_of(Some("sales"), "amount").unwrap(), 1);
        assert!(schema.index_of(None, "missing").is_err());
        assert!(schema.index_of(Some("other"), "amount").is_err());
    }

    #[test]
    fn headers_qualify_only_duplicates() {
        let schema = sales_schema();
        assert_eq!(schema.headers(), vec!["region", "amount"]);

        let joined = schema.concat(&Schema::new(vec![Field::qualified(
            "returns",
            "amount",
            DataType::Float64,
            false,
        )]));
        assert_eq!(
            joined.headers(),
            vec!["region", "sales.amount", "returns.amount"]
        );
    }

    #[test]
    fn headers_disambiguate_repeated_bare_names() {
        let schema = Schema::new(vec![
            Field::new("region", DataType::Utf8, true),
            Field::new("region", DataType::Utf8, true),
            Field::new("region_2", DataType::Utf8, true),
        ]);
        assert_eq!(schema.headers(), vec!["region", "region_2", "region_2_2"]);
    }

    #[test]
    fn projection_keeps_requested_order() {
        let schema = sales_schema();
        let projected = schema.project(&[1]).unwrap();
        assert_eq!(projected.len(), 1);
        assert_eq!(
            projected.field(0).map(Field::qualified_name),
            Some("sales.amount".to_string())
        );
    }
}
