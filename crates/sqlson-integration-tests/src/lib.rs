//! Hosts the end-to-end test suite in `tests/`.
//!
//! The crate has no library code of its own; keeping it as a workspace member
//! gives the integration tests a package to live in and lets them use the
//! public `sqlson` facade exactly as an embedder would.
