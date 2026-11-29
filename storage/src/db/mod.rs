pub mod value;
pub mod strings;
pub mod keys;
pub mod lists;
pub mod errors;

#[cfg(test)]
mod test;

pub use value::RedisValue;

use bytes::Bytes;
use std::array::from_fn;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::oneshot;

/// The global database state, shared across all Tokio tasks.
pub struct Db {
    pub(crate) namespaces: [Mutex<Namespace>; 16],
}

pub(crate) type Waiter = Arc<Mutex<Option<oneshot::Sender<(Bytes, Bytes)>>>>;
/// A single logical database (0 through 15).
pub struct Namespace {
    pub(crate) entries: HashMap<Bytes, RedisValue>,
    pub(crate) waiters: HashMap<Bytes, VecDeque<Waiter>>,
}

pub enum BlockingAction {
    Immediate(Bytes, Bytes), // (Key, Value)
    Wait(oneshot::Receiver<(Bytes, Bytes)>),
}

impl Db {
    pub fn new() -> Arc<Self> {
        let namespaces = from_fn(|_| {
            Mutex::new(Namespace {
                entries: HashMap::new(),
                waiters: HashMap::new(),
            })
        });

        Arc::new(Db { namespaces })
    }

    pub(crate) fn lock_namespace(&self, index: usize) -> MutexGuard<'_, Namespace> {
        self.namespaces[index].lock().unwrap()
    }

    pub(crate) fn is_valid_index(&self, index: usize) -> bool {
        index < self.namespaces.len()
    }

    /// Prepare a blocking pop operation across multiple keys.
    pub(crate) fn prepare_blocking_pop<F>(
            &self,
            db_index: usize,
            keys: &[Bytes],
            pop_fn: F,
    ) -> Result<BlockingAction, String> 
        where F: Fn(&mut RedisValue) -> Result<Option<Bytes>, String>,
    {
        let mut namespace = self.lock_namespace(db_index);

        // Atomic Check: Manually pop without re-locking the Db
        for key in keys {
            if let Some(val) = Db::internal_pop_and_cleanup(&mut namespace.entries, key, |val| pop_fn(val))? {
                return Ok(BlockingAction::Immediate(key.clone(), val));
            }
        }

        // Atomic Registration: No keys had data. Register the waiter BEFORE unlocking.
        let (tx, rx) = oneshot::channel();
        let waiter = Arc::new(Mutex::new(Some(tx)));

        for key in keys {
            namespace.waiters
                .entry(key.clone())
                .or_default()
                .push_back(Arc::clone(&waiter));
        }

        // The MutexGuard drops here automatically, making it safe to await the receiver.
        Ok(BlockingAction::Wait(rx))
    }
}