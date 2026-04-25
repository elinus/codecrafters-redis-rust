#![allow(unused_imports)]

mod thread_pool;
mod worker;

use crate::thread_pool::ThreadPool;
use std::collections::HashMap;
use std::fmt::format;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
};

fn main() {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").expect("Could not bind");

    let pool = ThreadPool::new(4);

    for stream in listener.incoming() {
        pool.execute(|| match stream {
            Ok(stream) => handle_connection(stream),
            Err(e) => {
                println!("error: {}", e);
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

    let mut resp_cmd = RespCommand {
        argc: 0,
        commands_size: vec![],
        commands: vec![],
        cmd_store: HashMap::new(),
    };

    loop {
        let mut line = String::new();
        let bytes_read = reader
            .read_line(&mut line)
            .expect("Failed to read from client");

        if bytes_read == 0 {
            break;
        }

        line = line.trim_end().to_string();

        if line.starts_with("*") {
            resp_cmd.argc = line[1..].parse().expect("Could not parse number");
        } else if line.starts_with("$") {
            resp_cmd
                .commands_size
                .push(line[1..].parse().unwrap_or_default());
        } else {
            resp_cmd.commands.push(line);
            if resp_cmd.commands.len() == resp_cmd.argc {
                handle_command(&mut resp_cmd, &mut writer);
                resp_cmd.reset()
            }
        }
    }
}

#[derive(Debug)]
struct RespCommand {
    argc: usize,
    commands_size: Vec<u32>,
    commands: Vec<String>,
    cmd_store: HashMap<String, String>,
}

impl RespCommand {
    fn reset(&mut self) {
        self.argc = 0;
        self.commands_size.clear();
        self.commands.clear();
        // self.cmd_store.clear();
    }
}

fn handle_command(resp_cmd: &mut RespCommand, stream_writer: &mut TcpStream) {
    if resp_cmd.commands.is_empty() {
        return;
    }
    let command = &resp_cmd.commands[0].to_lowercase();
    if command.contains("ping") {
        stream_writer
            .write_all(b"+PONG\r\n")
            .expect("Failed to write to client");
    } else if command.contains("echo") {
        for elem in &resp_cmd.commands[1..] {
            let output = format!("${}\r\n{}\r\n", elem.len(), elem);
            stream_writer
                .write_all(output.as_bytes())
                .expect("Failed to write to client");
        }
    } else if command.contains("set") {
        let key = resp_cmd.commands[1].to_lowercase();
        let value = resp_cmd.commands[2].clone();

        resp_cmd.cmd_store.insert(key, value);

        stream_writer.write_all(b"+OK\r\n").unwrap();
    } else if command.contains("get") {
        let key = resp_cmd.commands[1].to_lowercase();

        if let Some(val) = resp_cmd.cmd_store.get(&key) {
            let output = format!("${}\r\n{}\r\n", val.len(), val);
            stream_writer.write_all(output.as_bytes()).unwrap();
        } else {
            stream_writer.write_all(b"$-1\r\n").unwrap();
        }
    }
}
