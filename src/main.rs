#![allow(unused_imports)]

mod thread_pool;
mod worker;

use crate::thread_pool::ThreadPool;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
};

fn main() {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").expect("Could not bind");

    let pool = ThreadPool::new(4);

    for stream in listener.incoming() {
        pool.execute(|| {
            match stream {
                Ok(stream) => handle_connection(stream),
                Err(e) => {
                    println!("error: {}", e);
                }
            }
        });

    }
}

fn handle_connection(stream: TcpStream) {
    let mut reader = BufReader::new(&stream);
    let mut writer = reader
        .get_mut()
        .try_clone()
        .expect("Could not clone stream");

    loop {
        let mut line = String::new();
        let bytes_read = reader
            .read_line(&mut line)
            .expect("Failed to read from client");

        if bytes_read == 0 {
            break;
        }

        if line.to_lowercase().contains("ping") {
            writer
                .write_all(b"+PONG\r\n")
                .expect("Failed to write to client");
            writer.flush().expect("Failed to flush writer");
        }
    }
}
