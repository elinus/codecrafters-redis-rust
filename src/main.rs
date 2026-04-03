#![allow(unused_imports)]
use std::io::Write;
use std::net::TcpListener;

fn main() {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    loop {
        for stream in listener.incoming() {
            match stream {
                Ok(mut stream) => {
                    stream.write_all(b"+PONG\r\n").unwrap();
                }
                Err(e) => {
                    println!("error: {}", e);
                    break;
                }
            }
        }
    }
}
