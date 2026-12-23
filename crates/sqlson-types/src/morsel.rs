//! Optional catalog seam for parallel morsel scans.
//!
//! A catalog that can scan independent slices of a table concurrently
//! implements [`Catalog::scan_morsels`](crate::Catalog::scan_morsels) and
//! returns a [`ScanMorselSource`]. The executor runs the slices on worker
//! threads and concatenates their batches in [`ScanMorsel::ordinal`] order, so
//! from the outside a morsel scan is indistinguishable from a serial
//! [`Catalog::scan_with`](crate::Catalog::scan_with) with the same request.
//!
//! The default `scan_morsels` returns `Ok(None)`, so existing catalogs keep
//! working unchanged and are scanned serially.

use std::collections::hash_map::DefaultHasher;
use std::fmt;
use std::hash::{Hash, Hasher};

use crate::catalog::BatchStream;
use crate::error::Result;
use crate::value::Key;

/// One independently scannable slice of a table.
///
/// A slice's stream yields the slice's rows in table order, decoded exactly as
/// a serial scan would decode them (same projection and predicate).
pub struct ScanMorsel {
    /// Zero-based position of this slice in the table's logical row order.
    pub ordinal: usize,
    /// Stream over the slice's rows.
    pub stream: Box<dyn BatchStream>,
}

impl fmt::Debug for ScanMorsel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanMorsel")
            .field("ordinal", &self.ordinal)
            .finish_non_exhaustive()
    }
}

/// Produces the independently scannable slices of one table scan.
///
/// Slices are produced in [`ScanMorsel::ordinal`] order, starting from zero
/// and increasing by one. The source is only ever pulled from the thread that
/// consumes the scan, never from a worker.
pub trait ScanMorselSource: Send {
    /// Returns the next slice, or `None` after the last one.
    fn next_morsel(&mut self) -> Result<Option<ScanMorsel>>;

    /// The number of slices this source will produce, when known before the
    /// first slice is pulled. The executor uses it to decide whether a
    /// parallel scan is worthwhile.
    fn morsel_count(&self) -> Option<usize> {
        None
    }
}

/// Hashes a composite key so that any two key vectors that are equal element
/// wise under [`Key`] equality produce the same hash.
///
/// This is the hash used to route rows into hash partitions: because [`Key`]
/// hashes integral `int64`, `float64` and `decimal` values into one numeric
/// class, an integer row and an equal decimal row land in the same partition
/// and therefore in the same group, exactly as a serial hash aggregate would
/// group them. The hash is deterministic for the life of the process.
#[must_use]
pub fn hash_keys(keys: &[Key]) -> u64 {
    let mut hasher = DefaultHasher::new();
    keys.len().hash(&mut hasher);
    for key in keys {
        key.hash(&mut hasher);
    }
    hasher.finish()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::value::Value;
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    fn hash_one(key: &Key) -> u64 {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn equal_composite_keys_hash_alike_across_numeric_types() {
        let cases: &[(&[Value], &[Value])] = &[
            (
                &[Value::Int64(7)],
                &[Value::Decimal(
                    crate::decimal::Decimal::parse("7.00").unwrap(),
                )],
            ),
            (&[Value::Int64(0)], &[Value::Float64(-0.0)]),
            (
                &[Value::Float64(2.5), Value::Int64(1)],
                &[
                    Value::Decimal(crate::decimal::Decimal::parse("2.5").unwrap()),
                    Value::Int64(1),
                ],
            ),
        ];
        for (left, right) in cases {
            let left: Vec<Key> = Key::from_values(left);
            let right: Vec<Key> = Key::from_values(right);
            assert_eq!(left, right, "fixture keys must be equal");
            assert_eq!(hash_keys(&left), hash_keys(&right));
        }
    }

    #[test]
    fn hash_mixes_position_and_length() {
        let a = Key::new(&Value::Int64(1));
        let b = Key::new(&Value::Int64(2));
        assert_ne!(
            hash_keys(&[a.clone(), b.clone()]),
            hash_keys(&[b.clone(), a.clone()])
        );
        assert_ne!(
            hash_keys(std::slice::from_ref(&a)),
            hash_keys(&[a.clone(), a.clone()])
        );
        assert_ne!(hash_keys(&[]), hash_keys(&[a]));
    }

    #[test]
    fn partition_routing_agrees_with_key_equality() {
        // Every pair that compares equal must share a partition for any
        // partition count; this mirrors the join/group key contract.
        let integers = [i64::MIN, -1, 0, 1, 9_007_199_254_740_993, i64::MAX];
        let floats = [
            -9_223_372_036_854_775_808.0,
            -1.0,
            0.0,
            1.0,
            9_007_199_254_740_992.0,
            f64::NAN,
            f64::INFINITY,
        ];
        for integer in integers {
            for float in floats {
                let int_key = Key::new(&Value::Int64(integer));
                let float_key = Key::new(&Value::Float64(float));
                if int_key == float_key {
                    assert_eq!(hash_one(&int_key), hash_one(&float_key));
                }
            }
        }
    }
}
