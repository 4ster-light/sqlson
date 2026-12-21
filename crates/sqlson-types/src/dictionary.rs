//! String dictionaries for compact text keys.
//!
//! Joins, grouping and distinct operations repeatedly compare text values.
//! Interning each distinct string once lets those operators hash and compare
//! dense codes instead of cloning and hashing text for every row.

use std::collections::HashMap;
use std::sync::Arc;

use crate::error::{Error, Result};

/// A bidirectional mapping between distinct text values and dense `u32` codes.
///
/// Codes are assigned densely starting at zero and remain stable for the life
/// of the dictionary. `NULL` is not stored in the dictionary: callers represent
/// null values separately.
#[derive(Debug, Clone, Default)]
pub struct StringDictionary {
    values: Vec<Arc<str>>,
    index: HashMap<Arc<str>, u32>,
}

impl StringDictionary {
    /// Creates an empty dictionary.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty dictionary with room for `capacity` distinct strings.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            values: Vec::with_capacity(capacity),
            index: HashMap::with_capacity(capacity),
        }
    }

    /// Returns the code for `value`, assigning a new one if it is absent.
    pub fn intern(&mut self, value: &str) -> Result<u32> {
        if let Some(code) = self.index.get(value) {
            return Ok(*code);
        }
        let code = u32::try_from(self.values.len()).map_err(|_| {
            Error::Internal("string dictionary exceeds the u32 code space".to_string())
        })?;
        let stored: Arc<str> = Arc::from(value);
        self.values.push(Arc::clone(&stored));
        self.index.insert(stored, code);
        Ok(code)
    }

    /// Looks up `value` without inserting it.
    #[must_use]
    pub fn lookup(&self, value: &str) -> Option<u32> {
        self.index.get(value).copied()
    }

    /// Returns the text stored at `code`.
    #[must_use]
    pub fn resolve(&self, code: u32) -> Option<&str> {
        self.values.get(code as usize).map(AsRef::as_ref)
    }

    /// Number of distinct strings in the dictionary.
    #[must_use]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// True when no strings have been interned.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn interning_reuses_codes_and_round_trips_text() {
        let mut dictionary = StringDictionary::new();
        let north = dictionary.intern("north").unwrap();
        let south = dictionary.intern("south").unwrap();
        assert_eq!(north, 0);
        assert_eq!(south, 1);
        assert_eq!(dictionary.intern("north").unwrap(), north);
        assert_eq!(dictionary.len(), 2);
        assert_eq!(dictionary.lookup("south"), Some(south));
        assert_eq!(dictionary.lookup("west"), None);
        assert_eq!(dictionary.resolve(north), Some("north"));
        assert_eq!(dictionary.resolve(99), None);
        assert!(!dictionary.is_empty());
    }

    #[test]
    fn preserves_verbatim_text() {
        let mut dictionary = StringDictionary::new();
        let padded = dictionary.intern("  spaced  ").unwrap();
        let empty = dictionary.intern("").unwrap();
        assert_ne!(padded, empty);
        assert_eq!(dictionary.resolve(padded), Some("  spaced  "));
        assert_eq!(dictionary.resolve(empty), Some(""));
    }
}
