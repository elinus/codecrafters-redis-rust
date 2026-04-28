use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Condvar, Mutex},
};

pub struct Waiter {
    pub ready: Mutex<Option<String>>,
    pub condvar: Condvar,
}

pub struct ListStore {
    pub lists: Mutex<HashMap<String, VecDeque<String>>>,
    pub waiters: Mutex<HashMap<String, VecDeque<Arc<Waiter>>>>,
}

pub type SharedListStore = Arc<ListStore>;
