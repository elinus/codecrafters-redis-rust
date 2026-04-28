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

// Removes a waiter from the map after a timeout. An rpush racing with the
// timeout could have already consumed and removed it, so this is best-effort.
fn remove_waiter(list_store: &SharedListStore, key: &str, waiter: &Arc<Waiter>) {
    let _lists = list_store.lists.lock().unwrap(); // maintain lock order
    if let Ok(mut waiters) = list_store.waiters.lock() {
        if let Some(q) = waiters.get_mut(key) {
            q.retain(|w| !Arc::ptr_eq(w, waiter));
        }
    }
}

// Shared push logic for RPUSH and LPUSH.
//
// If a client is blocked on BLPOP for this key, hand the value directly to
// the oldest waiter instead of touching the list — this avoids a push/pop
// round-trip and preserves FIFO waiter ordering.
//
// The `push` closure captures the directional difference:
//   RPUSH passes `push_back`, LPUSH passes `push_front`.
// Returns true if delivered directly to a waiter, false if pushed to list.
fn deliver_or_push<F>(
    list_store: &SharedListStore,
    key: &str,
    value: &str,
    push: F,
) -> bool
where
    F: FnOnce(&mut VecDeque<String>, String),
{
    // Hold BOTH locks simultaneously to prevent any BLPOP from slipping
    // between the waiter check and the list write.
    let mut lists = list_store.lists.lock().unwrap();
    let mut waiters = list_store.waiters.lock().unwrap();

    if let Some(waiter) = waiters.get_mut(key).and_then(|q| q.pop_front()) {
        let mut ready = waiter.ready.lock().unwrap();
        *ready = Some(value.to_owned());
        waiter.condvar.notify_one();
        true
    } else {
        let queue = lists.entry(key.to_owned()).or_insert_with(VecDeque::new);
        push(queue, value.to_owned());
        false
    }
}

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

    for value in values {
        deliver_or_push(list_store, &key, value, |q, v| q.push_back(v));
    }

    // Re-read the list length after all pushes. Some values may have been
    // delivered directly to waiters so the list length alone would be wrong
    // if we tried to track it incrementally across the loop.
    let mut len = list_store
        .lists
        .lock()
        .unwrap()
        .get(&key)
        .map(|q| q.len())
        .unwrap_or(0);

    for value in values {
        if deliver_or_push(list_store, &key, value, |q, v| q.push_back(v)) {
            len += 1; // delivered to waiter; list didn't grow but logical length did
        } else {
            len = list_store
                .lists
                .lock()
                .unwrap()
                .get(&key)
                .map(|q| q.len())
                .unwrap_or(0);
        }
    }

    write!(writer, ":{}\r\n", len)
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

    let key = args[1].to_lowercase();
    let values = &args[2..];

    for value in values {
        deliver_or_push(list_store, &key, value, |q, v| q.push_front(v));
    }

    let mut len = list_store
        .lists
        .lock()
        .unwrap()
        .get(&key)
        .map(|q| q.len())
        .unwrap_or(0);

    for value in values {
        if deliver_or_push(list_store, &key, value, |q, v| q.push_back(v)) {
            len += 1; // delivered to waiter; list didn't grow but logical length did
        } else {
            len = list_store
                .lists
                .lock()
                .unwrap()
                .get(&key)
                .map(|q| q.len())
                .unwrap_or(0);
        }
    }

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

    let key = args[1].to_lowercase();
    let mut store = list_store.lists.lock().unwrap();

    if args.len() > 2 {
        // COUNT variant: LPOP key count — returns an array of up to `count`
        // elements, or an empty array if the key does not exist.
        let count: usize = args[2].parse().unwrap_or(0);
        let popped = match store.get_mut(&key) {
            Some(q) => (0..count).filter_map(|_| q.pop_front()).collect(),
            None => vec![],
        };
        write_array(writer, &popped)
    } else {
        // Scalar variant: LPOP key — returns a bulk string or null.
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
    // Parse as i64 to preserve negative indices before normalization.
    let start_raw: i64 = args[2].parse().unwrap_or(0);
    let end_raw: i64 = args[3].parse().unwrap_or(-1);

    let mut store = list_store.lists.lock().unwrap();

    // make_contiguous collapses the internal ring-buffer into a single slice
    // so we can index into it without copying.
    let queue = match store.get_mut(&key) {
        Some(dq) => dq.make_contiguous(),
        None => return write_empty_array(writer),
    };

    let len = queue.len() as i64;
    // normalize_index maps negative indices (e.g. -1 → last element) into
    // the [0, len) range, clamping out-of-bounds values.
    let start = normalize_index(start_raw, len, false);
    let end = normalize_index(end_raw, len, true);

    if start > end {
        return write_empty_array(writer);
    }

    write_array(writer, &queue[start as usize..=end as usize])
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
    let len = store.get(&key).map(|q| q.len()).unwrap_or(0);
    write!(writer, ":{}\r\n", len)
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
    // Redis allows fractional seconds (e.g. 0.3). Parsing as u64 would
    // silently truncate "0.3" to 0, causing an infinite block.
    let timeout_secs: f64 = args[2].parse().unwrap_or(0.0);

    // Fast path: if data is already present, pop and return immediately
    // without registering a waiter at all.
    {
        let mut lists = list_store.lists.lock().unwrap();
        if let Some(value) = lists.get_mut(&key).and_then(|q| q.pop_front()) {
            return write_array(writer, &[key, value]);
        }
    }

    // Slow path: register this thread as a waiter. An incoming rpush/lpush
    // will find this waiter and deliver the value directly without touching
    // the list, then signal the condvar.
    let waiter = Arc::new(Waiter {
        ready: Mutex::new(None),
        condvar: Condvar::new(),
    });

    list_store
        .waiters
        .lock()
        .unwrap()
        .entry(key.clone())
        .or_insert_with(VecDeque::new)
        .push_back(waiter.clone());

    // Lock ready before blocking. If a push arrives between registering the
    // waiter above and calling wait below, the value will already be in
    // ready and wait returns immediately.
    let mut delivered = waiter.ready.lock().unwrap();

    if timeout_secs == 0.0 {
        // timeout == 0 means block indefinitely; loop handles spurious wakeups.
        while delivered.is_none() {
            delivered = waiter.condvar.wait(delivered).unwrap();
        }
    } else {
        let deadline = std::time::Instant::now()
            + std::time::Duration::from_secs_f64(timeout_secs);

        loop {
            let remaining =
                deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                // Deadline passed before the loop could call wait_timeout.
                remove_waiter(list_store, &key, &waiter);
                return writer.write_all(b"*-1\r\n");
            }
            let (g, timed_out) =
                waiter.condvar.wait_timeout(delivered, remaining).unwrap();
            delivered = g;
            if delivered.is_some() {
                break;
            }
            if timed_out.timed_out() {
                remove_waiter(list_store, &key, &waiter);
                return writer.write_all(b"*-1\r\n");
            }
            // Spurious wakeup: neither a value nor a real timeout — loop again.
        }
    }

    let value = delivered.take().unwrap();
    write_array(writer, &[key, value])
}
