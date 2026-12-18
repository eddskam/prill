//! Business rules that don't touch I/O: value types, validation, parsing.
//! Everything here is unit-testable without a database.

pub mod dataset_file;
pub mod eval_spec;
pub mod model;
pub mod password;
pub mod text;
