use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::sync::{Arc, Mutex};

use oxbeam_core::{Pid, Process};

use crate::{Keys, RegisterError};

struct Inner<K, V> {
    keys: Keys,
    state: Mutex<State<K, V>>,
}

struct State<K, V> {
    entries: HashMap<K, Vec<(Process, V)>>,
    watchers: HashSet<Pid>,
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
                state: Mutex::new(State {
                    entries: HashMap::new(),
                    watchers: HashSet::new(),
                }),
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
    pub fn register(&self, key: K, process: &Process, value: V) -> Result<(), RegisterError> {
        let handle = tokio::runtime::Handle::current();
        let mut state = self
            .inner
            .state
            .lock()
            .expect("registry state lock poisoned");
        if !process.is_alive() {
            return Err(RegisterError::NoProc);
        }
        if self.inner.keys == Keys::Unique
            && let Some(entries) = state.entries.get_mut(&key)
        {
            entries.retain(|(holder, _)| holder.is_alive());
            if let Some((holder, _)) = entries.first() {
                return Err(RegisterError::AlreadyRegistered(holder.pid()));
            }
        }
        let pid = process.pid();
        if !state.watchers.contains(&pid) {
            let inner = Arc::downgrade(&self.inner);
            let wait = process.wait();
            handle.spawn(async move {
                wait.await;
                if let Some(inner) = inner.upgrade() {
                    let mut state = inner.state.lock().expect("registry state lock poisoned");
                    state.entries.retain(|_, entries| {
                        entries.retain(|(holder, _)| holder.pid() != pid);
                        !entries.is_empty()
                    });
                    state.watchers.remove(&pid);
                }
            });
            state.watchers.insert(pid);
        }
        state
            .entries
            .entry(key)
            .or_default()
            .push((process.clone(), value));
        Ok(())
    }

    /// Removes entries for the process under the key.
    pub fn unregister(&self, key: &K, pid: Pid) {
        let mut state = self
            .inner
            .state
            .lock()
            .expect("registry state lock poisoned");
        if let Some(entries) = state.entries.get_mut(key) {
            entries.retain(|(process, _)| process.pid() != pid);
            if entries.is_empty() {
                state.entries.remove(key);
            }
        }
    }

    /// Returns the live entries under the key.
    pub fn lookup(&self, key: &K) -> Vec<(Process, V)> {
        let state = self
            .inner
            .state
            .lock()
            .expect("registry state lock poisoned");
        state
            .entries
            .get(key)
            .into_iter()
            .flatten()
            .filter(|(process, _)| process.is_alive())
            .cloned()
            .collect()
    }

    /// Returns the first live entry under the key.
    pub fn whereis(&self, key: &K) -> Option<(Process, V)> {
        self.lookup(key).into_iter().next()
    }

    /// Calls the callback for each live entry under the key.
    pub fn dispatch<F: FnMut(&Process, &V)>(&self, key: &K, mut f: F) {
        for (process, value) in self.lookup(key) {
            f(&process, &value);
        }
    }

    /// Returns the keys registered by the process.
    pub fn keys(&self, pid: Pid) -> Vec<K> {
        let state = self
            .inner
            .state
            .lock()
            .expect("registry state lock poisoned");
        state
            .entries
            .iter()
            .filter(|(_, entries)| {
                entries
                    .iter()
                    .any(|(process, _)| process.pid() == pid && process.is_alive())
            })
            .map(|(key, _)| key.clone())
            .collect()
    }

    /// Returns the number of live entries.
    pub fn len(&self) -> usize {
        let state = self
            .inner
            .state
            .lock()
            .expect("registry state lock poisoned");
        state
            .entries
            .values()
            .flatten()
            .filter(|(process, _)| process.is_alive())
            .count()
    }

    /// Returns whether there are no live entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
