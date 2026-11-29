use bytes::Bytes;

use crate::{db::{Db, value::RedisValue, errors::ERR_WRONGTYPE_OPERATION}};

impl Db {
    pub(crate) fn set(&self, db_index: usize, key: Bytes, value: Bytes){
        let mut namespace = self.lock_namespace(db_index);
        
        // Wrap the raw bytes in the RedisValue::String variant
        namespace.entries.insert(key, RedisValue::String(value));
    }

    pub(crate) fn get(&self, db_index: usize, key: &[u8]) -> Result<Option<Bytes>, String> {
        let namespace = self.lock_namespace(db_index);

        match namespace.entries.get(key) {
            Some(RedisValue::String(val)) => Ok(Some(val.clone())),
            Some(_) => Err(ERR_WRONGTYPE_OPERATION.to_string()),
            None => Ok(None),
        }
    }
}