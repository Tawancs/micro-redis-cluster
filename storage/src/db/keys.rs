use bytes::Bytes;
use std::collections::HashMap;

use crate::db::{Db, RedisValue};

impl Db {
    pub(crate) fn exists(&self, db_index: usize, key: &[u8]) -> bool {
        let namespace = self.lock_namespace(db_index);
        namespace.entries.contains_key(key)
    }

    /// Runs `f` with exclusive access to every key in one namespace.
    ///
    /// This is the escape hatch for anything that has to happen atomically
    /// across many keys, e.g. removing a whole batch of keys during slot
    /// migration so no client sees half of them gone. Keep `f` quick: every
    /// other request on this namespace waits for it, and never `.await` inside.
    ///
    /// Blocked BLPOP/BRPOP waiters are not exposed, so they can't be broken.
    /// Panics if `db_index` is out of range (check with `is_valid_index`).
    pub fn with_data<R>(
        &self,
        db_index: usize,
        f: impl FnOnce(&mut HashMap<Bytes, RedisValue>) -> R,
    ) -> R {
        let mut namespace = self.lock_namespace(db_index);
        f(&mut namespace.entries)
    }
}
