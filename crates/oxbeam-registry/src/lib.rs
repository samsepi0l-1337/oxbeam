//! An Elixir-style registry for unique or duplicate process keys.
//!
//! Entries are removed automatically when their process exits. Duplicate keys
//! support pubsub through dispatch. Requires `panic = "unwind"`.

mod error;
mod keys;
mod registry;

pub use error::RegisterError;
pub use keys::Keys;
pub use registry::Registry;
