/// The number of processes allowed under a key.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Keys {
    /// One process per key.
    Unique,
    /// Multiple entries per key.
    Duplicate,
}
