use bytes::Bytes;
use std::collections::{VecDeque, HashMap};
use std::sync::MutexGuard;


use crate::db::{Db, value::RedisValue, Namespace};

impl Db {
    /// Inserts values at the head of the list. Returns the new length.
    pub(crate) fn lpush(&self, db_index: usize, key: Bytes, values: Vec<Bytes>) -> Result<usize, String> {
        self.push_with_handoff(db_index, key, values, |entry, vals| {
            entry.lpush(vals)
        })
    } 

    /// Inserts values at the tail of the list. Returns the new length.
    pub(crate) fn rpush(&self, db_index: usize, key: Bytes, values: Vec<Bytes>) -> Result<usize, String> {
        self.push_with_handoff(db_index, key, values, |entry, vals| {
            entry.rpush(vals)
        })
    }

    // A shared, lock-free helper for popping and garbage collection
    pub(crate) fn internal_pop_and_cleanup<F>(
        entries: &mut HashMap<Bytes, RedisValue>,
        key: &Bytes,
        pop_op: F,
    ) -> Result<Option<Bytes>, String>
    where
        F: FnOnce(&mut RedisValue) -> Result<Option<Bytes>, String>,
    {
        let result = if let Some(val) = entries.get_mut(key) {
            pop_op(val)?
        } else {
            return Ok(None);
        };

        if let Some(RedisValue::List(list)) = entries.get(key) {
            if list.is_empty() {
                entries.remove(key);
            }
        }
        
        Ok(result)
    }

    fn push_with_handoff<F>(
        &self,
        db_index: usize,
        key: Bytes,
        values: Vec<Bytes>,
        push_op: F,
    ) -> Result<usize, String>
    where
        F: FnOnce(&mut RedisValue, Vec<Bytes>) -> Result<usize, String>,
    {
        let mut namespace = self.lock_namespace(db_index);
        let mut actual_pushes = Vec::new();
        let mut hand_off_count = 0;

        // Intercept values for waiting clients
        for val in values {
            let mut handed_off = false;

            if let Some(waiters) = namespace.waiters.get_mut(&key) {
                while let Some(waiter) = waiters.pop_front() {
                    // if None meant the waiter was already dropped, we skip it
                    if let Some(tx) = waiter.lock().unwrap().take() {
                        if tx.send((key.clone(), val.clone())).is_ok() {
                            handed_off = true;
                            hand_off_count += 1;
                            break;
                        }
                    }
                }
                if waiters.is_empty() {
                    namespace.waiters.remove(&key);
                }
            }

            if !handed_off {
                actual_pushes.push(val);
            }
        }

        // Execute the provided database push closure if elements remain
        if !actual_pushes.is_empty() {
            let entry = self.get_or_create_list(&mut namespace, key);
            let final_len = push_op(entry, actual_pushes)?;
            Ok(final_len + hand_off_count) 
        } else {
            Ok(hand_off_count)
        }
    }

    pub(crate) fn get_or_create_list<'a>(
        &self, 
        namespace: &'a mut MutexGuard<'_, Namespace>, 
        key: Bytes
    ) -> &'a mut RedisValue 
    {
        namespace.entries.entry(key)
                         .or_insert_with(|| RedisValue::List(VecDeque::new()))
    }
}