use bytes::Bytes;
use std::collections::{VecDeque, HashMap};
use std::sync::MutexGuard;


use crate::db::{Db, value::RedisValue, Namespace};
use crate::db::errors::ERR_WRONGTYPE;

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

    /// Returns the elements between `start` and `stop` (inclusive).
    /// A missing key is treated as an empty list.
    pub(crate) fn lrange(&self, db_index: usize, key: &[u8], start: i64, stop: i64) -> Result<Vec<Bytes>, String> {
        let namespace = self.lock_namespace(db_index);

        let list = match namespace.entries.get(key) {
            Some(RedisValue::List(list)) => list,
            Some(_) => return Err(ERR_WRONGTYPE.to_string()),
            None => return Ok(Vec::new()),
        };

        match Self::resolve_range(list.len(), start, stop) {
            // Bytes::clone is cheap (reference counted), so copying the slice out is fine.
            Some((from, to)) => Ok(list.range(from..=to).cloned().collect()),
            None => Ok(Vec::new()),
        }
    }

    /// Returns the length of the list. A missing key has length 0.
    pub(crate) fn llen(&self, db_index: usize, key: &[u8]) -> Result<usize, String> {
        let namespace = self.lock_namespace(db_index);

        match namespace.entries.get(key) {
            Some(RedisValue::List(list)) => Ok(list.len()),
            Some(_) => Err(ERR_WRONGTYPE.to_string()),
            None => Ok(0),
        }
    }

    /// Helper: Converts Redis-style (possibly negative) indices into a valid
    /// inclusive range `(from, to)` for a list of length `len`.
    /// Returns None when the range is empty.
    ///
    /// Rules (same as real Redis):
    ///   - Negative index counts from the end: -1 is the last element.
    ///   - `start` below 0 is clamped to 0.
    ///   - `stop` past the end is clamped to the last element.
    ///   - If `start > stop` or `start` is past the end, the range is empty.
    pub(crate) fn resolve_range(len: usize, start: i64, stop: i64) -> Option<(usize, usize)> {
        let len = len as i64;

        let start = if start < 0 { (len + start).max(0) } else { start };
        let stop = if stop < 0 { len + stop } else { stop.min(len - 1) };

        if len == 0 || start > stop || start >= len {
            return None;
        }

        Some((start as usize, stop as usize))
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