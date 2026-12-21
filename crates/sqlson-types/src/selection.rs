//! Selection vectors: compact lists of row positions inside a batch.
//!
//! Alive rows after a filter are represented as positions into the source
//! batch instead of copying every column immediately. Operators can keep that
//! selection and materialize only the columns and rows they actually need.

/// Ordered row positions selected from a batch.
///
/// Positions are zero-based indices into the source batch. The vector preserves
/// order and may contain repeated positions when a join expands one row into
/// several output rows.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SelectionVector {
    indices: Vec<usize>,
}

impl SelectionVector {
    /// Creates an empty selection.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty selection with room for `capacity` positions.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            indices: Vec::with_capacity(capacity),
        }
    }

    /// Builds a selection from a boolean mask.
    ///
    /// `true` entries become selected row positions in ascending order.
    #[must_use]
    pub fn from_mask(mask: &[bool]) -> Self {
        let mut selection = Self::with_capacity(mask.len());
        for (index, keep) in mask.iter().enumerate() {
            if *keep {
                selection.indices.push(index);
            }
        }
        selection
    }

    /// Builds a selection containing every position in `start..end`.
    #[must_use]
    pub fn from_range(start: usize, end: usize) -> Self {
        Self {
            indices: (start..end).collect(),
        }
    }

    /// Appends one row position.
    pub fn push(&mut self, index: usize) {
        self.indices.push(index);
    }

    /// Appends every position from an iterator.
    pub fn extend(&mut self, indices: impl IntoIterator<Item = usize>) {
        self.indices.extend(indices);
    }

    /// Number of selected positions.
    #[must_use]
    pub fn len(&self) -> usize {
        self.indices.len()
    }

    /// True when no positions are selected.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    /// The selected positions as a slice.
    #[must_use]
    pub fn as_slice(&self) -> &[usize] {
        &self.indices
    }

    /// Iterates over the selected positions.
    pub fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        self.indices.iter().copied()
    }

    /// Consumes the selection and returns its positions.
    #[must_use]
    pub fn into_indices(self) -> Vec<usize> {
        self.indices
    }
}

impl IntoIterator for SelectionVector {
    type Item = usize;
    type IntoIter = std::vec::IntoIter<usize>;

    fn into_iter(self) -> Self::IntoIter {
        self.indices.into_iter()
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn from_mask_keeps_true_positions_in_order() {
        let selection = SelectionVector::from_mask(&[false, true, false, true, true]);
        assert_eq!(selection.len(), 3);
        assert_eq!(selection.as_slice(), &[1, 3, 4]);
        assert_eq!(selection.iter().collect::<Vec<_>>(), vec![1, 3, 4]);
    }

    #[test]
    fn from_range_and_extend_build_arbitrary_positions() {
        let mut selection = SelectionVector::from_range(2, 4);
        selection.extend([0, 2]);
        assert_eq!(selection.into_indices(), vec![2, 3, 0, 2]);
    }
}
