#![allow(unused_imports)]
use std::io::{Read, Write};
use std::net::TcpListener;

fn main() {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    let mut buffer = String::new();

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                stream.read_to_string(&mut buffer).unwrap();
                println!("{}", buffer);
                stream.write_all(b"+PONG\r\n").unwrap();
            }
            Err(e) => {
                println!("error: {}", e);
                break;
            }
        }
    }
}
