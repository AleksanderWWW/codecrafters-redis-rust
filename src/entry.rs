use std::{
    collections::VecDeque,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::stream::Stream;

fn now_milis() -> u128 {
    SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Time went backwards")
            .as_millis()
}

#[derive(Debug, Clone)]
pub enum EntryType {
    Str(String),
    Int(i64),
    List(VecDeque<String>),
    Stream(Stream),
}

#[derive(Debug, Clone)]
pub struct Entry {
    pub val: EntryType,
    pub expires_at: Option<u128>,
    pub last_modified: u128,
}

impl Entry {
    pub fn new(val: EntryType) -> Self {
        Self {
            val,
            expires_at: None,
            last_modified: now_milis()
        }
    }

    pub fn with_ttl(val: EntryType, ttl_ms: u128) -> Self {
        let now_ms = now_milis();
        Self {
            val,
            expires_at: Some(now_ms + ttl_ms),
            last_modified: now_ms
        }
    }

    pub fn is_expired(&self) -> bool {
        match self.expires_at {
            None => false,
            Some(expires_at) => {
                expires_at
                    < SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .expect("Time went backwards")
                        .as_millis()
            }
        }
    }
}
