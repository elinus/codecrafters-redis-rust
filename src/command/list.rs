use crate::{
    resp::{
        normalize_index, write_array, write_bulk, write_empty_array, write_null,
    },
    store::list::{SharedListStore, Waiter},
};
use std::{
    collections::VecDeque,
    io::Write,
    net::TcpStream,
    sync::{Arc, Condvar, Mutex},
};

pub fn handle_rpush(
    args: &[String],
    list_store: &SharedListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 3 {
        return writer
            .write_all(b"-ERR wrong number of arguments for 'rpush'\r\n");
    }

    let key = args[1].to_lowercase();
    let values = &args[2..];

    let mut logical_len = {
        let lists = list_store.lists.lock().unwrap();

        lists.get(&key)
            .map(|q| q.len())
            .unwrap_or(0)
    };

    for value in values {

        if let Some(waiter) = {
            let mut waiters = list_store.waiters.lock().unwrap();

            waiters
                .get_mut(&key)
                .and_then(|q| q.pop_front())
        } {

            // deliver directly
            let mut ready = waiter.ready.lock().unwrap();
            *ready = Some(value.clone());

            waiter.condvar.notify_one();

            // count as pushed
            logical_len += 1;

        } else {

            let mut lists = list_store.lists.lock().unwrap();

            let queue = lists
                .entry(key.clone())
                .or_insert_with(VecDeque::new);

            queue.push_back(value.clone());

            logical_len = queue.len();
        }
    }

    write!(writer, ":{}\r\n", logical_len)
}

pub fn handle_lpush(
    args: &[String],
    list_store: &SharedListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 3 {
        return writer
            .write_all(b"-ERR wrong number of arguments for 'lpush'\r\n");
    }

    let key = args[1].to_lowercase(); // keys are case-insensitive
    let values = &args[2..]; // one or more values, preserve case

    for value in values {
        // Is someone blocked waiting?
        if let Some(waiter) = {
            let mut waiters = list_store.waiters.lock().unwrap();
            waiters.get_mut(&key).and_then(|q| q.pop_front())
        } {
            // Hand value directly to oldest waiter
            let mut ready = waiter.ready.lock().unwrap();
            *ready = Some(value.clone());
            waiter.condvar.notify_one();
        } else {
            // Nobody waiting; push normally
            let mut lists = list_store.lists.lock().unwrap();
            let queue = lists.entry(key.clone()).or_insert_with(VecDeque::new);
            queue.push_front(value.clone());
        }
    }

    let len = {
        let lists = list_store.lists.lock().unwrap();
        lists.get(&key).map(|q| q.len()).unwrap_or(0)
    };

    write!(writer, ":{}\r\n", len)
}

pub fn handle_lpop(
    args: &[String],
    list_store: &SharedListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 2 {
        return writer
            .write_all(b"-ERR wrong number of arguments for 'lpop'\r\n");
    }

    let key = args[1].to_lowercase(); // keys are case-insensitive

    if args.len() > 2 {
        let to_remove = args[2].parse().unwrap_or(0);
        let mut store = list_store.lists.lock().unwrap();

        let popped = if let Some(queue) = store.get_mut(&key) {
            (0..to_remove).filter_map(|_| queue.pop_front()).collect()
        } else {
            vec![]
        };
        write_array(writer, &popped)
    } else {
        let mut store = list_store.lists.lock().unwrap();
        match store.get_mut(&key).and_then(|q| q.pop_front()) {
            Some(value) => write_bulk(writer, &value),
            None => write_null(writer),
        }
    }
}

pub fn handle_lrange(
    args: &[String],
    list_store: &SharedListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 4 {
        return writer
            .write_all(b"-ERR wrong number of arguments for 'lrange'\r\n");
    }

    let key = args[1].to_lowercase();

    // Parse as i64 so negative indices are preserved
    let start_raw: i64 = args[2].parse().unwrap_or(0);
    let end_raw: i64 = args[3].parse().unwrap_or(-1);

    let mut store = list_store.lists.lock().unwrap();

    let queue = match store.get_mut(&key) {
        Some(dq) => dq.make_contiguous(),
        None => return write_empty_array(writer),
    };

    let len = queue.len() as i64;

    let start = normalize_index(start_raw, len, false);
    let end = normalize_index(end_raw, len, true);

    if start > end {
        return write_empty_array(writer);
    }

    let slice = &queue[start as usize..=end as usize].to_vec();

    write_array(writer, &slice)
}

pub fn handle_llen(
    args: &[String],
    list_store: &SharedListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 2 {
        return writer
            .write_all(b"-ERR wrong number of arguments for 'llen'\r\n");
    }

    let key = args[1].to_lowercase();
    let store = list_store.lists.lock().unwrap();

    let queue = match store.get(&key) {
        Some(dq) => dq,
        None => return writer.write_all(b":0\r\n"),
    };
    write!(writer, ":{}\r\n", queue.len())
}

pub fn handle_blpop(
    args: &[String],
    list_store: &SharedListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 3 {
        return writer
            .write_all(b"-ERR wrong number of arguments for 'blpop'\r\n");
    }

    let key = args[1].to_lowercase();
    let timeout_secs: f64 = args[2].parse().unwrap_or(0.0);

    // Fast path: list has data
    {
        let mut lists = list_store.lists.lock().unwrap();

        if let Some(queue) = lists.get_mut(&key) {
            if let Some(value) = queue.pop_front() {
                return write_array(writer, &vec![key.clone(), value]);
            }
        }
    }

    // Need to block
    let waiter = Arc::new(Waiter {
        ready: Mutex::new(None),
        condvar: Condvar::new(),
    });

    {
        let mut waiters = list_store.waiters.lock().unwrap();

        waiters
            .entry(key.clone())
            .or_insert_with(VecDeque::new)
            .push_back(waiter.clone());
    }

    let mut delivered = waiter.ready.lock().unwrap();

    if timeout_secs == 0.0 {
        while delivered.is_none() {
            delivered = waiter.condvar.wait(delivered).unwrap();
        }
    } else {
        let dur = std::time::Duration::from_secs_f64(timeout_secs);
        let deadline = std::time::Instant::now() + dur;

        loop {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                // cleanup (bug #2 from earlier)
                if let Ok(mut waiters) = list_store.waiters.lock() {
                    if let Some(q) = waiters.get_mut(&key) {
                        q.retain(|w| !Arc::ptr_eq(w, &waiter));
                    }
                }
                return writer.write_all(b"*-1\r\n");
            }
            let (g, result) = waiter.condvar.wait_timeout(delivered, remaining).unwrap();
            delivered = g;
            if delivered.is_some() { break; }
            if result.timed_out() {
                if let Ok(mut waiters) = list_store.waiters.lock() {
                    if let Some(q) = waiters.get_mut(&key) {
                        q.retain(|w| !Arc::ptr_eq(w, &waiter));
                    }
                }
                return writer.write_all(b"*-1\r\n");
            }
        }
    }

    let value = delivered.take().unwrap();
    write_array(writer, &vec![key, value])
}
