use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Instant,
};

pub type Store = Arc<Mutex<HashMap<String, Entry>>>;

#[derive(Debug, Clone)]
pub struct Entry {
    pub value: String,
    expires_at: Option<Instant>,
}

impl Entry {
    pub fn new(value: String) -> Self {
        Self {
            value,
            expires_at: None,
        }
    }

    pub fn with_expiry(value: String, expires_at: Instant) -> Self {
        Self {
            value,
            expires_at: Some(expires_at),
        }
    }

    pub fn is_expired(&self) -> bool {
        self.expires_at.map_or(false, |t| Instant::now() > t)
    }
}
