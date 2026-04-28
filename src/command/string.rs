use crate::{
    resp::{write_bulk, write_null},
    store::kv::{Entry, Store},
};
use std::{
    io::Write,
    net::TcpStream,
    time::{Duration, Instant},
};

pub fn handle_set(
    args: &[String],
    store: &Store,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 3 {
        return writer
            .write_all(b"-ERR wrong number of arguments for 'set'\r\n");
    }

    let key = args[1].to_lowercase();
    let value = args[2].clone();

    let entry = if args.len() >= 5 {
        let flag = args[3].to_lowercase();
        let time_val: u64 = args[4].parse().unwrap_or(0);

        let duration = match flag.as_str() {
            "ex" => Duration::from_secs(time_val),
            "px" => Duration::from_millis(time_val),
            _ => return writer.write_all(b"-ERR syntax error\r\n"),
        };

        Entry::with_expiry(value, Instant::now() + duration)
    } else {
        Entry::new(value)
    };

    store.lock().unwrap().insert(key, entry);
    writer.write_all(b"+OK\r\n")
}

pub fn handle_get(
    args: &[String],
    store: &Store,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 2 {
        return writer
            .write_all(b"-ERR wrong number of arguments for 'get'\r\n");
    }

    let key = args[1].to_lowercase();
    let mut store = store.lock().unwrap();

    if let Some(e) = store.get(&key) {
        if e.is_expired() {
            store.remove(&key);
        }
    }
    match store.get(&key) {
        Some(entry) => write_bulk(writer, &entry.value),
        None => write_null(writer),
    }
}
