use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex};

use oxbeam_core::{Pid, Process};

use crate::{Keys, RegisterError};

struct Inner<K, V> {
    keys: Keys,
    _entries: Mutex<HashMap<K, Vec<(Process, V)>>>,
}

/// A registry mapping keys to processes and values.
pub struct Registry<K, V> {
    inner: Arc<Inner<K, V>>,
}

impl<K, V> Clone for Registry<K, V> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<K, V> Registry<K, V>
where
    K: Eq + Hash + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    /// Creates a registry with the given key mode.
    pub fn new(keys: Keys) -> Self {
        Self {
            inner: Arc::new(Inner {
                keys,
                _entries: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Returns the key mode.
    pub fn keys_mode(&self) -> Keys {
        self.inner.keys
    }

    /// Registers a process and value under a key.
    ///
    /// Panics outside a tokio runtime when spawning the exit watcher.
    pub fn register(&self, _key: K, _process: &Process, _value: V) -> Result<(), RegisterError> {
        Err(RegisterError::NoProc)
    }

    /// Removes entries for the process under the key.
    pub fn unregister(&self, _key: &K, _pid: Pid) {}

    /// Returns the live entries under the key.
    pub fn lookup(&self, _key: &K) -> Vec<(Process, V)> {
        Vec::new()
    }

    /// Returns the first live entry under the key.
    pub fn whereis(&self, _key: &K) -> Option<(Process, V)> {
        None
    }

    /// Calls the callback for each live entry under the key.
    pub fn dispatch<F: FnMut(&Process, &V)>(&self, _key: &K, _f: F) {}

    /// Returns the keys registered by the process.
    pub fn keys(&self, _pid: Pid) -> Vec<K> {
        Vec::new()
    }

    /// Returns the number of live entries.
    pub fn len(&self) -> usize {
        0
    }

    /// Returns whether there are no live entries.
    pub fn is_empty(&self) -> bool {
        true
    }
}
