mod command;
mod resp;
mod server;
mod store;
mod thread_pool;

use thread_pool::pool::ThreadPool;

use crate::store::list::ListStore;
use std::collections::VecDeque;
use std::{
    collections::HashMap,
    net::TcpListener,
    sync::{Arc, Mutex},
};
use store::{kv::Store, list::SharedListStore};

const ADDR: &str = "127.0.0.1:6379";
const THREAD_COUNT: usize = 4;

fn main() {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind(ADDR).expect("Could not bind");

    let pool = ThreadPool::new(THREAD_COUNT);
    let store: Store = Arc::new(Mutex::new(HashMap::new()));

    let list_store = ListStore {
        lists: Mutex::new(HashMap::new()),
        waiters: Mutex::new(HashMap::new()),
    };

    let shared_list_store: SharedListStore = Arc::new(list_store);

    for stream in listener.incoming() {
        let store = Arc::clone(&store);
        let list_store = Arc::clone(&shared_list_store);
        pool.execute(move || match stream {
            Ok(stream) => server::handle_connection(stream, store, list_store),
            Err(e) => {
                println!("error: {}", e);
            }
        });
    }
}
