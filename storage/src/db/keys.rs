use crate::db::{Db};

impl Db {
    pub(crate) fn exists(&self, db_index: usize, key: &[u8]) -> bool {
        let namespace = self.lock_namespace(db_index);
        namespace.entries.contains_key(key)
    }
}