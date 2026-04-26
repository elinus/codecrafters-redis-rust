#![allow(unused_imports)]

mod thread_pool;
mod worker;

use crate::thread_pool::ThreadPool;

use std::{
    collections::{HashMap, VecDeque},
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

const ADDR: &str = "127.0.0.1:6379";
const THREAD_COUNT: usize = 4;

type Store = Arc<Mutex<HashMap<String, Entry>>>;
type ListStore = Arc<Mutex<HashMap<String, VecDeque<String>>>>;

#[derive(Debug, Clone)]
struct Entry {
    value: String,
    expires_at: Option<Instant>,
}

impl Entry {
    fn new(value: String) -> Self {
        Self {
            value,
            expires_at: None,
        }
    }

    fn with_expiry(value: String, expires_at: Instant) -> Self {
        Self {
            value,
            expires_at: Some(expires_at),
        }
    }

    fn is_expired(&self) -> bool {
        self.expires_at.map_or(false, |t| Instant::now() > t)
    }
}

fn main() {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind(ADDR).expect("Could not bind");

    let pool = ThreadPool::new(THREAD_COUNT);
    let store: Store = Arc::new(Mutex::new(HashMap::new()));
    let list_store: ListStore = Arc::new(Mutex::new(HashMap::new()));

    for stream in listener.incoming() {
        let store = Arc::clone(&store);
        let list_store = Arc::clone(&list_store);
        pool.execute(move || match stream {
            Ok(stream) => handle_connection(stream, store, list_store),
            Err(e) => {
                println!("error: {}", e);
            }
        });
    }
}

fn handle_connection(stream: TcpStream, store: Store, list_store: ListStore) {
    let mut reader = BufReader::new(&stream);
    let mut writer = stream.try_clone().expect("Could not clone stream");

    let mut args: Vec<String> = Vec::new();
    let mut expected_argc = 0usize;

    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => break, // client disconnected
            Ok(_) => {}
            Err(e) => {
                eprintln!("Read error: {e}");
                break;
            }
        }

        let line = line.trim_end();

        if let Some(rest) = line.strip_prefix('*') {
            // Array header: *<count>
            expected_argc = rest.parse().unwrap_or(0);
            args.clear();
        } else if line.starts_with('$') {
            // Bulk-string length prefix — the value follows on the next line,
            // so we just skip this line and read the value below.
        } else {
            args.push(line.to_string());
            if args.len() == expected_argc {
                if let Err(e) = handle_command(&args, &store, &list_store, &mut writer) {
                    eprintln!("Command error: {e}");
                }
                args.clear();
                expected_argc = 0;
            }
        }
    }
}

fn handle_command(
    args: &[String],
    store: &Store,
    list_store: &ListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    let command = match args.first() {
        Some(cmd) => cmd.to_lowercase(),
        None => return Ok(()),
    };

    match command.as_str() {
        "ping" => writer.write_all(b"+PONG\r\n")?,
        "echo" => {
            for arg in &args[1..] {
                write!(writer, "${}\r\n{}\r\n", arg.len(), arg)?;
            }
        }
        "set" => handle_set(args, store, writer)?,
        "get" => handle_get(args, store, writer)?,
        "rpush" => handle_rpush(args, list_store, writer)?,
        "lpush" => handle_lpush(args, list_store, writer)?,
        "lrange" => handle_lrange(args, list_store, writer)?,
        "llen" => handle_llen(args, list_store, writer)?,
        "lpop" => handle_lpop(args, list_store, writer)?,
        _ => writer.write_all(b"-ERR unknown command\r\n")?,
    }

    Ok(())
}

fn handle_set(args: &[String], store: &Store, writer: &mut TcpStream) -> std::io::Result<()> {
    if args.len() < 3 {
        return writer.write_all(b"-ERR wrong number of arguments for 'set'\r\n");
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

fn handle_get(args: &[String], store: &Store, writer: &mut TcpStream) -> std::io::Result<()> {
    if args.len() < 2 {
        return writer.write_all(b"-ERR wrong number of arguments for 'get'\r\n");
    }

    let key = args[1].to_lowercase();
    let store = store.lock().unwrap();

    match store.get(&key).filter(|e| !e.is_expired()) {
        Some(entry) => write!(writer, "${}\r\n{}\r\n", entry.value.len(), entry.value),
        None => writer.write_all(b"$-1\r\n"),
    }
}

fn handle_rpush(
    args: &[String],
    list_store: &ListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 3 {
        return writer.write_all(b"-ERR wrong number of arguments for 'rpush'\r\n");
    }

    let key = args[1].to_lowercase(); // keys are case-insensitive
    let values = &args[2..]; // one or more values, preserve case

    let mut store = list_store.lock().unwrap();
    let queue = store.entry(key).or_insert_with(VecDeque::new);
    for value in values {
        queue.push_back(value.clone());
    }
    write!(writer, ":{}\r\n", queue.len())
}

fn handle_lpush(
    args: &[String],
    list_store: &ListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 3 {
        return writer.write_all(b"-ERR wrong number of arguments for 'lpush'\r\n");
    }

    let key = args[1].to_lowercase(); // keys are case-insensitive
    let values = &args[2..]; // one or more values, preserve case

    let mut store = list_store.lock().unwrap();
    let queue = store.entry(key).or_insert_with(VecDeque::new);
    for value in values {
        queue.push_front(value.clone());
    }
    write!(writer, ":{}\r\n", queue.len())
}

fn handle_lpop(
    args: &[String],
    list_store: &ListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 2 {
        return writer.write_all(b"-ERR wrong number of arguments for 'lpop'\r\n");
    }

    let key = args[1].to_lowercase(); // keys are case-insensitive

    if args.len() >= 2 {
        let to_remove = args[2].parse().unwrap_or(0);
        let mut store = list_store.lock().unwrap();
        let queue = store.entry(key).or_insert_with(VecDeque::new);

        let mut counter = 0;
        write!(writer, "*{}\r\n", to_remove)?;
        while !queue.is_empty() && counter < to_remove {
            if let Some(value) = queue.pop_front() {
                write!(writer, "${}\r\n{}\r\n", value.len(), value)?;
            }
            counter += 1;
        }
        Ok(())
    } else {
        let mut store = list_store.lock().unwrap();
        let queue = store.entry(key).or_insert_with(VecDeque::new);
        match queue.pop_front() {
            Some(value) => {
                write!(writer, "${}\r\n{}\r\n", value.len(), value)
            }
            None => writer.write_all(b"$-1\r\n"),
        }
    }
}

fn handle_lrange(
    args: &[String],
    list_store: &ListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 4 {
        return writer.write_all(b"-ERR wrong number of arguments for 'lrange'\r\n");
    }

    let key = args[1].to_lowercase(); // keys are case-insensitive
    let mut store = list_store.lock().unwrap();

    let queue = match store.get_mut(&key) {
        Some(dq) => dq.make_contiguous(),
        None => return writer.write_all(b"*0\r\n"),
    };

    let len = queue.len() as i64;

    // Parse as i64 so negative indices are preserved
    let start_raw: i64 = args[2].parse().unwrap_or(0);
    let end_raw: i64 = args[3].parse().unwrap_or(-1);

    // Resolve negatives: -1 → last element, -2 → second-to-last, etc.
    let start = if start_raw < 0 {
        (len + start_raw).max(0)
    } else {
        start_raw.min(len)
    };
    let end = if end_raw < 0 {
        (len + end_raw).max(-1)
    } else {
        end_raw.min(len - 1)
    };

    if start > end {
        return writer.write_all(b"*0\r\n");
    }

    let slice = &queue[start as usize..=end as usize];

    write!(writer, "*{}\r\n", slice.len())?;
    for elem in slice {
        write!(writer, "${}\r\n{}\r\n", elem.len(), elem)?;
    }

    Ok(())
}

fn handle_llen(
    args: &[String],
    list_store: &ListStore,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    if args.len() < 2 {
        return writer.write_all(b"-ERR wrong number of arguments for 'llen'\r\n");
    }

    let key = args[1].to_lowercase();
    let store = list_store.lock().unwrap();

    let queue = match store.get(&key) {
        Some(dq) => dq,
        None => return writer.write_all(b":0\r\n"),
    };
    write!(writer, ":{}\r\n", queue.len())?;

    Ok(())
}
